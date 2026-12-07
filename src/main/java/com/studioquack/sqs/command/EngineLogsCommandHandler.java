package com.studioquack.sqs.command;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.channel.command.DaemonCommand;
import com.studioquack.sqs.channel.command.DaemonCommandHandler;
import com.studioquack.sqs.channel.command.DaemonCommandOutcome;
import com.studioquack.sqs.engine.quota.NodeExecutionMeter;
import com.studioquack.sqs.execution.store.SubPiInvocationRepository;
import com.studioquack.sqs.runtime.SubProcessCompletionRegistry;
import com.studioquack.sqs.sandbox.redactor.Redactor;
import com.studioquack.sqs.status.log.SandboxLogEntity;
import com.studioquack.sqs.status.log.SandboxLogRepository;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Component;

import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Serves the reverse-channel {@code engine-logs} pull command: returns a bounded, PHI-minimal view of the
 * daemon's local {@code sandbox_log} records — either for a single {@code workflowExecutionId} or
 * incrementally since an ISO-8601 {@code since} cursor — along with the daemon's current unflushed
 * {@code pendingNodeExecutions} count. Exists so the control plane does not have to rely solely on
 * daemon-initiated log/quota pushes: the control plane can actively pull execution logs over the reverse
 * channel (WireGuard overlay, with HMAC-authenticated HTTPS heartbeat fallback when the overlay is
 * unreachable) to reconcile node executions and verify system-managed integrity checks.
 */
@Slf4j
@Component
public class EngineLogsCommandHandler implements DaemonCommandHandler {

    /**
     * BE wire type; must match the control plane.
     */
    public static final String TYPE = "engine-logs";

    static final int DEFAULT_LIMIT = 100;
    static final int MAX_LIMIT = 200;

    private final ObjectMapper objectMapper;
    private final SandboxLogRepository repository;
    private final ObjectProvider<NodeExecutionMeter> nodeExecutionMeter;
    private final Redactor redactor;
    private final ObjectProvider<SubProcessCompletionRegistry> subProcessRegistry;
    private final SubPiInvocationRepository subPiInvocationRepository;

    public EngineLogsCommandHandler(ObjectMapper objectMapper,
                                    SandboxLogRepository repository,
                                    ObjectProvider<NodeExecutionMeter> nodeExecutionMeter) {
        this(objectMapper, repository, nodeExecutionMeter, null, null, null);
    }

    public EngineLogsCommandHandler(ObjectMapper objectMapper,
                                    SandboxLogRepository repository,
                                    ObjectProvider<NodeExecutionMeter> nodeExecutionMeter,
                                    Redactor redactor) {
        this(objectMapper, repository, nodeExecutionMeter, redactor, null, null);
    }

    @Autowired
    public EngineLogsCommandHandler(ObjectMapper objectMapper,
                                    SandboxLogRepository repository,
                                    ObjectProvider<NodeExecutionMeter> nodeExecutionMeter,
                                    @Autowired(required = false) Redactor redactor,
                                    ObjectProvider<SubProcessCompletionRegistry> subProcessRegistry,
                                    @Autowired(required = false) SubPiInvocationRepository subPiInvocationRepository) {
        this.objectMapper = objectMapper;
        this.repository = repository;
        this.nodeExecutionMeter = nodeExecutionMeter;
        this.redactor = redactor != null ? redactor : new Redactor();
        this.subProcessRegistry = subProcessRegistry;
        this.subPiInvocationRepository = subPiInvocationRepository;
    }

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public DaemonCommandOutcome handle(DaemonCommand command) {
        EngineLogsPayload payload = null;
        String rawPayload = command == null ? null : command.payload();
        if (StringUtils.isNotBlank(rawPayload)) {
            try {
                payload = objectMapper.readValue(rawPayload, EngineLogsPayload.class);
            } catch (Exception parse) {
                return DaemonCommandOutcome.failed("engine-logs: malformed payload: " + message(parse));
            }
        }
        int limit = clampLimit(payload == null ? null : payload.limit());
        String runId = payload == null ? null : StringUtils.trimToNull(payload.workflowExecutionId());
        String sinceRaw = payload == null ? null : StringUtils.trimToNull(payload.since());

        OffsetDateTime since = null;
        if (sinceRaw != null) {
            try {
                since = OffsetDateTime.parse(sinceRaw);
            } catch (DateTimeParseException badDate) {
                return DaemonCommandOutcome.failed("engine-logs: invalid ISO-8601 'since': " + sinceRaw);
            }
        }

        try {
            PageRequest page = PageRequest.of(0, limit);
            List<SandboxLogRepository.EngineLogSummaryRow> summaries = querySummaries(runId, since, limit, page);

            List<EngineLogEntry> rows = new ArrayList<>(summaries.size());
            OffsetDateTime latestCdate = null;
            for (SandboxLogRepository.EngineLogSummaryRow s : summaries) {
                if (s == null) {
                    continue;
                }
                rows.add(toEntry(s));
                if (s.cdate() != null && (latestCdate == null || s.cdate().isAfter(latestCdate))) {
                    latestCdate = s.cdate();
                }
            }
            NodeExecutionMeter meter = nodeExecutionMeter == null ? null : nodeExecutionMeter.getIfAvailable();
            long pending = meter == null ? 0L : meter.pendingCount();
            OffsetDateTime ceiling = OffsetDateTime.now().plusMinutes(1);
            if (latestCdate != null && latestCdate.isAfter(ceiling)) {
                latestCdate = OffsetDateTime.now();
            }
            String nextCursor = latestCdate != null ? latestCdate.toString() : sinceRaw;

            EngineLogsResult result = new EngineLogsResult(runId, pending, nextCursor, rows);
            log.debug("engine-logs.done run={} since={} rows={} pending={}",
                    runId, sinceRaw, rows.size(), pending);
            return DaemonCommandOutcome.ok(objectMapper.writeValueAsString(result));
        } catch (Exception ex) {
            log.warn("engine-logs.failed run={} since={}: {}", runId, sinceRaw, ex.toString());
            return DaemonCommandOutcome.failed("engine-logs failed: " + message(ex));
        }
    }

    private List<SandboxLogRepository.EngineLogSummaryRow> querySummaries(String runId,
                                                                          OffsetDateTime since,
                                                                          int limit,
                                                                          PageRequest page) {
        if (runId != null && since != null) {
            List<String> family = RunDetailsSupport.expandRunFamily(
                    runId, subProcessRegistry, subPiInvocationRepository);
            List<SandboxLogRepository.EngineLogSummaryRow> proj = family.size() > 1
                    ? repository.findSummaryByRunInAndAfter(family, since, page)
                    : repository.findSummaryByRunAndAfter(runId, since, page);
            if (proj != null && !proj.isEmpty()) {
                return proj;
            }
            List<SandboxLogEntity> legacy = family.size() > 1
                    ? repository.findByWorkflowExecutionIdInOrderByCdateAsc(family)
                    : repository.findByWorkflowExecutionIdOrderByCdateAsc(runId);
            if (legacy == null || legacy.isEmpty()) {
                return List.of();
            }
            return legacy.stream()
                    .filter(e -> e != null && e.getCdate() != null && e.getCdate().isAfter(since))
                    .limit(limit)
                    .map(EngineLogsCommandHandler::toSummary)
                    .toList();
        }
        if (runId != null) {
            List<String> family = RunDetailsSupport.expandRunFamily(
                    runId, subProcessRegistry, subPiInvocationRepository);
            List<SandboxLogRepository.EngineLogSummaryRow> proj = family.size() > 1
                    ? repository.findSummaryByRunIn(family, page)
                    : repository.findSummaryByRun(runId, page);
            if (proj != null && !proj.isEmpty()) {
                return proj;
            }
            List<SandboxLogEntity> legacy = family.size() > 1
                    ? repository.findByWorkflowExecutionIdInOrderByCdateAsc(family)
                    : repository.findByWorkflowExecutionIdOrderByCdateAsc(runId);
            if (legacy == null || legacy.isEmpty()) {
                return List.of();
            }
            return legacy.stream()
                    .filter(java.util.Objects::nonNull)
                    .limit(limit)
                    .map(EngineLogsCommandHandler::toSummary)
                    .toList();
        }
        if (since != null) {
            List<SandboxLogRepository.EngineLogSummaryRow> proj = repository.findSummaryAfter(since, page);
            if (proj != null && !proj.isEmpty()) {
                return proj;
            }
            List<SandboxLogEntity> legacy = repository.findAfter(since, page);
            return legacy == null ? List.of() : legacy.stream()
                    .filter(java.util.Objects::nonNull)
                    .map(EngineLogsCommandHandler::toSummary)
                    .toList();
        }
        List<SandboxLogRepository.EngineLogSummaryRow> proj = repository.findSummaryRecent(page);
        if (proj != null && !proj.isEmpty()) {
            List<SandboxLogRepository.EngineLogSummaryRow> ordered = new ArrayList<>(proj);
            Collections.reverse(ordered);
            return ordered;
        }
        List<SandboxLogEntity> recent = repository.findRecent(page);
        if (recent == null || recent.isEmpty()) {
            return List.of();
        }
        List<SandboxLogEntity> copy = new ArrayList<>(recent);
        Collections.reverse(copy);
        return copy.stream()
                .filter(java.util.Objects::nonNull)
                .map(EngineLogsCommandHandler::toSummary)
                .toList();
    }

    private static SandboxLogRepository.EngineLogSummaryRow toSummary(SandboxLogEntity e) {
        return new SandboxLogRepository.EngineLogSummaryRow(
                e.getId(),
                e.getWorkflowExecutionId(),
                e.getNodeId(),
                e.getNodeName(),
                e.getStatus(),
                e.getLanguage(),
                e.getDurationMs(),
                e.getExitCode(),
                e.getFailureKind(),
                e.getErrorMessage(),
                e.getCdate(),
                e.getRetry());
    }

    private EngineLogEntry toEntry(SandboxLogRepository.EngineLogSummaryRow e) {
        return new EngineLogEntry(
                e.id(),
                e.workflowExecutionId(),
                e.nodeId(),
                e.nodeName(),
                e.status(),
                e.language(),
                e.durationMs(),
                e.exitCode(),
                e.failureKind(),
                e.errorMessage() == null ? null : redactor.redact(e.errorMessage()),
                e.cdate() == null ? null : e.cdate().toString(),
                Boolean.TRUE.equals(e.retry()) ? Boolean.TRUE : null);
    }

    private static int clampLimit(Integer raw) {
        if (raw == null || raw <= 0) {
            return DEFAULT_LIMIT;
        }
        return Math.min(raw, MAX_LIMIT);
    }

    private static String message(Throwable t) {
        return t.getMessage() == null ? t.toString() : t.getMessage();
    }

    /**
     * Optional pull selector: specific run, incremental cursor, or most recent rows.
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    record EngineLogsPayload(String workflowExecutionId, String since, Integer limit) {
    }

    /**
     * Compact, PHI-free node execution log row for reverse-channel verification and reconciliation.
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record EngineLogEntry(
            String logId,
            String workflowExecutionId,
            String nodeId,
            String nodeName,
            String status,
            String language,
            Long durationMs,
            Integer exitCode,
            String failureKind,
            String errorMessage,
            String cdate,
            Boolean retry) {
    }

    /**
     * Command output returned over the reverse channel.
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    record EngineLogsResult(
            String workflowExecutionId,
            long pendingNodeExecutions,
            String nextCursor,
            List<EngineLogEntry> rows) {
    }
}
