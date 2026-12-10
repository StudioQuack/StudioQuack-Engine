package com.studioquack.sqs.command;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.studioquack.sqs.execution.store.SubPiInvocationEntity;
import com.studioquack.sqs.execution.store.SubPiInvocationRepository;
import com.studioquack.sqs.runtime.SubProcessCompletionRegistry;
import com.studioquack.sqs.sandbox.redactor.Redactor;
import com.studioquack.sqs.status.log.SandboxLogEntity;
import com.studioquack.sqs.status.log.SandboxLogRepository;
import com.studioquack.sqs.status.log.SandboxLogWireRow;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Shared shaping for on-demand run reads: scrub every field, drop I/O when the caller
 * may not see it, and recognise a retention tombstone when the local log rows are gone.
 */
final class RunDetailsSupport {

    static final int MAX_PAGE_SIZE = 50;
    static final int DEFAULT_PAGE_SIZE = 50;
    static final int DEFAULT_MAX_STREAM_BYTES = 262_144;
    static final int MAX_RESPONSE_BYTES = 8 * 1024 * 1024;
    static final int MAX_RUN_FAMILY_SIZE = 256;

    private static final String TOMBSTONE_SQL =
            "SELECT purged_at, retention_summary, policy_mode FROM purged_run_tombstone WHERE workflow_execution_id = ?";

    private RunDetailsSupport() {
    }

    /**
     * Resolves {@code runId} plus every function-port sub-process child run id (including nested
     * invocations) across both the live registry and the durable invocation index.
     */
    static List<String> expandRunFamily(
            String runId,
            ObjectProvider<SubProcessCompletionRegistry> subProcessRegistryProvider,
            SubPiInvocationRepository subPiInvocationRepository) {
        if (runId == null || runId.isBlank()) {
            return List.of();
        }
        String clean = runId.trim();
        Set<String> family = new LinkedHashSet<>();
        ArrayDeque<String> queue = new ArrayDeque<>();
        family.add(clean);
        queue.add(clean);

        SubProcessCompletionRegistry registry = null;
        if (subProcessRegistryProvider != null) {
            try {
                registry = subProcessRegistryProvider.getIfAvailable();
            } catch (RuntimeException ignored) {
                registry = null;
            }
        }
        if (registry != null) {
            try {
                for (String member : registry.familyRunIds(clean)) {
                    if (family.size() >= MAX_RUN_FAMILY_SIZE) {
                        break;
                    }
                    if (member != null && !member.isBlank() && family.add(member.trim())) {
                        queue.add(member.trim());
                    }
                }
            } catch (RuntimeException ignored) {
                // Fall back to durable invocation table and root run id.
            }
        }

        while (!queue.isEmpty() && family.size() < MAX_RUN_FAMILY_SIZE) {
            String cur = queue.poll();
            if (subPiInvocationRepository != null) {
                try {
                    List<SubPiInvocationEntity> children =
                            subPiInvocationRepository.findByParentExecutionIdOrderByIdAsc(cur);
                    if (children != null) {
                        for (SubPiInvocationEntity inv : children) {
                            if (family.size() >= MAX_RUN_FAMILY_SIZE) {
                                break;
                            }
                            if (inv == null || inv.getChildExecutionId() == null
                                    || inv.getChildExecutionId().isBlank()) {
                                continue;
                            }
                            String child = inv.getChildExecutionId().trim();
                            if (family.add(child)) {
                                queue.add(child);
                            }
                        }
                    }
                } catch (RuntimeException ignored) {
                    // Missing index table or slice test stub: keep already discovered ids.
                }
            }
            if (registry != null && family.size() < MAX_RUN_FAMILY_SIZE) {
                try {
                    for (String child : registry.directChildRunIds(cur)) {
                        if (family.size() >= MAX_RUN_FAMILY_SIZE) {
                            break;
                        }
                        if (child != null && !child.isBlank() && family.add(child.trim())) {
                            queue.add(child.trim());
                        }
                    }
                } catch (RuntimeException ignored) {
                    // Keep already discovered ids.
                }
            }
        }
        return new ArrayList<>(family);
    }

    /** Loads chronologically ordered sandbox logs for a run and all of its function-port sub-processes. */
    static List<SandboxLogEntity> loadRunFamilyLogs(
            SandboxLogRepository repository,
            String runId,
            ObjectProvider<SubProcessCompletionRegistry> subProcessRegistryProvider,
            SubPiInvocationRepository subPiInvocationRepository) {
        List<String> family = expandRunFamily(runId, subProcessRegistryProvider, subPiInvocationRepository);
        if (family.size() <= 1) {
            return repository.findByWorkflowExecutionIdOrderByCdateAsc(runId);
        }
        return repository.findByWorkflowExecutionIdInOrderByCdateAsc(family);
    }

    /** Matches node ids ignoring an optional {@code node_} prefix. */
    static boolean sameNodeId(String expected, String actual) {
        if (expected == null || actual == null) {
            return false;
        }
        return normalizeNodeId(expected).equals(normalizeNodeId(actual));
    }

    private static String normalizeNodeId(String raw) {
        String trimmed = raw.trim();
        return trimmed.startsWith("node_") ? trimmed.substring(5) : trimmed;
    }

    static int page(Integer page) {
        return page == null || page < 0 ? 0 : page;
    }

    static int pageSize(Integer pageSize) {
        if (pageSize == null || pageSize < 1) {
            return DEFAULT_PAGE_SIZE;
        }
        return Math.min(MAX_PAGE_SIZE, pageSize);
    }

    static int maxStreamBytes(Integer maxStreamBytes) {
        if (maxStreamBytes == null || maxStreamBytes < 1) {
            return DEFAULT_MAX_STREAM_BYTES;
        }
        return Math.min(DEFAULT_MAX_STREAM_BYTES, maxStreamBytes);
    }

    /** Inclusive page slice. A start past the end yields an empty list. */
    static <T> List<T> slice(List<T> rows, int page, int pageSize) {
        if (rows == null || rows.isEmpty()) {
            return List.of();
        }
        int from = page * pageSize;
        if (from >= rows.size()) {
            return List.of();
        }
        int to = Math.min(rows.size(), from + pageSize);
        return new ArrayList<>(rows.subList(from, to));
    }

    static boolean includeIo(Boolean includeIo) {
        return includeIo == null || includeIo;
    }

    /**
     * Scrubs every string the row will leave the process with. When {@code includeIo} is false the
     * payload and stream fields are omitted entirely.
     */
    static SandboxLogWireRow scrub(Redactor redactor, SandboxLogWireRow row, boolean includeIo, int maxStreamBytes) {
        if (row == null) {
            return null;
        }
        Redactor scrubber = redactor == null ? new Redactor() : redactor;
        boolean keepIo = includeIo;
        return new SandboxLogWireRow(
                redact(scrubber, row.nodeId()),
                redact(scrubber, row.nodeName()),
                redact(scrubber, row.status()),
                row.exitCode(),
                row.durationMs(),
                redact(scrubber, row.language()),
                redact(scrubber, row.containerId()),
                keepIo ? clip(redact(scrubber, row.stdout()), maxStreamBytes) : null,
                keepIo ? clip(redact(scrubber, row.stderr()), maxStreamBytes) : null,
                redact(scrubber, row.errorMessage()),
                keepIo ? scrubber.redactTree(row.input()) : null,
                keepIo ? scrubber.redactTree(row.output()) : null,
                keepIo ? scrubber.redactTree(row.appliedInputs()) : null,
                redactList(scrubber, row.unknownInputParameters()),
                redact(scrubber, row.failureKind()),
                redact(scrubber, row.postureNote()),
                redact(scrubber, row.cdate()),
                redact(scrubber, row.logId()),
                row.retry(),
                keepIo ? scrubber.redactTree(row.editedInput()) : null,
                keepIo ? scrubber.redactTree(row.editedOutput()) : null);
    }

    /**
     * Attaches saved operator parameter edits onto each node's latest FAILED row when I/O is enabled.
     */
    static List<SandboxLogWireRow> overlayOverrides(
            String runId,
            List<SandboxLogWireRow> rows,
            com.studioquack.sqs.execution.store.OperatorInputOverrideStore overrideStore,
            boolean includeIo) {
        if (!includeIo || overrideStore == null || rows == null || rows.isEmpty()
                || runId == null || runId.isBlank()) {
            return rows;
        }
        java.util.Map<String, Integer> latestFailedIdxByNode = new java.util.HashMap<>();
        for (int i = 0; i < rows.size(); i++) {
            SandboxLogWireRow row = rows.get(i);
            if (row == null || row.nodeId() == null || row.nodeId().isBlank()) {
                continue;
            }
            if ("FAILED".equalsIgnoreCase(row.status())) {
                latestFailedIdxByNode.put(normalizeNodeId(row.nodeId()), i);
            }
        }
        if (latestFailedIdxByNode.isEmpty()) {
            return rows;
        }
        List<SandboxLogWireRow> updated = new ArrayList<>(rows);
        for (Map.Entry<String, Integer> entry : latestFailedIdxByNode.entrySet()) {
            String nodeId = entry.getKey();
            int idx = entry.getValue();
            try {
                var editedIn = overrideStore.loadOverride(runId, nodeId).orElse(null);
                var editedOut = overrideStore.loadOutputOverride(runId, nodeId).orElse(null);
                if (editedIn != null || editedOut != null) {
                    updated.set(idx, updated.get(idx).withEditedIo(editedIn, editedOut));
                }
            } catch (RuntimeException ignored) {
                // Keep original row when override lookup fails.
            }
        }
        return updated;
    }

    /**
     * Looks up a retention tombstone. A missing table or a missing store returns null so a slice
     * test that has no tombstone table still answers with an empty run.
     */
    static Tombstone tombstone(JdbcTemplate jdbc, String workflowExecutionId) {
        if (jdbc == null || workflowExecutionId == null || workflowExecutionId.isBlank()) {
            return null;
        }
        try {
            List<Map<String, Object>> rows = jdbc.queryForList(TOMBSTONE_SQL, workflowExecutionId);
            if (rows == null || rows.isEmpty()) {
                return null;
            }
            Map<String, Object> row = rows.get(0);
            Object purgedAt = first(row, "purged_at", "purgedAt");
            Object summary = first(row, "retention_summary", "retentionSummary", "policy_mode", "policyMode", "reason");
            return new Tombstone(purgedAt == null ? null : String.valueOf(purgedAt),
                    summary == null ? null : String.valueOf(summary));
        } catch (DataAccessException missing) {
            return null;
        }
    }

    static String purgedBody(ObjectMapper mapper, String workflowExecutionId, Tombstone tombstone) throws Exception {
        ObjectNode body = mapper.createObjectNode();
        body.put("status", "PURGED_BY_RETENTION");
        body.put("workflowExecutionId", workflowExecutionId);
        if (tombstone.purgedAt() != null) {
            body.put("purgedAt", tombstone.purgedAt());
        }
        if (tombstone.policySummary() != null) {
            body.put("policySummary", tombstone.policySummary());
        }
        return mapper.writeValueAsString(body);
    }

    /**
     * Shrinks {@code rows} until the JSON body is at most {@link #MAX_RESPONSE_BYTES}.
     * Returns whether any row was dropped.
     */
    static boolean fit(ObjectMapper mapper, ObjectNode body, List<SandboxLogWireRow> rows) throws Exception {
        boolean truncated = false;
        body.set("rows", mapper.valueToTree(rows));
        while (mapper.writeValueAsString(body).getBytes(StandardCharsets.UTF_8).length > MAX_RESPONSE_BYTES
                && rows.size() > 1) {
            rows.remove(rows.size() - 1);
            truncated = true;
            body.set("rows", mapper.valueToTree(rows));
        }
        if (mapper.writeValueAsString(body).getBytes(StandardCharsets.UTF_8).length > MAX_RESPONSE_BYTES
                && !rows.isEmpty()) {
            SandboxLogWireRow only = rows.get(0);
            rows.set(0, new SandboxLogWireRow(
                    only.nodeId(), only.nodeName(), only.status(), only.exitCode(), only.durationMs(),
                    only.language(), only.containerId(), clip(only.stdout(), 1024), clip(only.stderr(), 1024),
                    clip(only.errorMessage(), 1024), null, null, null, only.unknownInputParameters(),
                    only.failureKind(), only.postureNote(), only.cdate(), only.logId(), only.retry()));
            truncated = true;
            body.set("rows", mapper.valueToTree(rows));
        }
        return truncated;
    }

    private static Object first(Map<String, Object> row, String... keys) {
        for (String key : keys) {
            if (row.containsKey(key) && row.get(key) != null) {
                return row.get(key);
            }
            for (Map.Entry<String, Object> entry : row.entrySet()) {
                if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(key) && entry.getValue() != null) {
                    return entry.getValue();
                }
            }
        }
        return null;
    }

    private static String redact(Redactor redactor, String value) {
        return value == null ? null : redactor.redact(value);
    }

    private static List<String> redactList(Redactor redactor, List<String> values) {
        if (values == null) {
            return null;
        }
        List<String> out = new ArrayList<>(values.size());
        for (String value : values) {
            out.add(redact(redactor, value));
        }
        return out;
    }

    private static String clip(String value, int maxBytes) {
        if (value == null || maxBytes < 1) {
            return value;
        }
        byte[] raw = value.getBytes(StandardCharsets.UTF_8);
        if (raw.length <= maxBytes) {
            return value;
        }
        return new String(raw, 0, maxBytes, StandardCharsets.UTF_8);
    }

    record Tombstone(String purgedAt, String policySummary) {
    }
}
