package com.studioquack.sqs.command;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.studioquack.sqs.channel.command.DaemonCommand;
import com.studioquack.sqs.channel.command.DaemonCommandHandler;
import com.studioquack.sqs.channel.command.DaemonCommandOutcome;
import com.studioquack.sqs.execution.store.SubPiInvocationRepository;
import com.studioquack.sqs.runtime.SubProcessCompletionRegistry;
import com.studioquack.sqs.sandbox.redactor.Redactor;
import com.studioquack.sqs.status.log.SandboxLogEntity;
import com.studioquack.sqs.status.log.SandboxLogRepository;
import com.studioquack.sqs.status.log.SandboxLogRowMapper;
import com.studioquack.sqs.status.log.SandboxLogWireRow;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 * Serves {@code run-node-io}: the scrubbed input, output, and streams for one node of one run.
 * A run that retention already removed answers with the tombstone instead of an empty node.
 */
@Slf4j
@Component
public class RunNodeIoCommandHandler implements DaemonCommandHandler {

    public static final String TYPE = "run-node-io";

    private final ObjectMapper objectMapper;
    private final SandboxLogRepository repository;
    private final SandboxLogRowMapper rowMapper;
    private final Redactor redactor;
    private final JdbcTemplate jdbcTemplate;
    private final ObjectProvider<SubProcessCompletionRegistry> subProcessRegistry;
    private final SubPiInvocationRepository subPiInvocationRepository;

    @Autowired(required = false)
    private com.studioquack.sqs.execution.store.OperatorInputOverrideStore operatorInputOverrideStore;

    public RunNodeIoCommandHandler(ObjectMapper objectMapper,
                                   SandboxLogRepository repository,
                                   SandboxLogRowMapper rowMapper,
                                   Redactor redactor,
                                   JdbcTemplate jdbcTemplate) {
        this(objectMapper, repository, rowMapper, redactor, jdbcTemplate, null, null);
    }

    @Autowired
    public RunNodeIoCommandHandler(ObjectMapper objectMapper,
                                   SandboxLogRepository repository,
                                   SandboxLogRowMapper rowMapper,
                                   Redactor redactor,
                                   @Autowired(required = false) JdbcTemplate jdbcTemplate,
                                   ObjectProvider<SubProcessCompletionRegistry> subProcessRegistry,
                                   @Autowired(required = false) SubPiInvocationRepository subPiInvocationRepository) {
        this.objectMapper = objectMapper;
        this.repository = repository;
        this.rowMapper = rowMapper;
        this.redactor = redactor;
        this.jdbcTemplate = jdbcTemplate;
        this.subProcessRegistry = subProcessRegistry;
        this.subPiInvocationRepository = subPiInvocationRepository;
    }

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public DaemonCommandOutcome handle(DaemonCommand command) {
        NodeIoPayload payload;
        try {
            payload = objectMapper.readValue(
                    command.payload() == null ? "{}" : command.payload(), NodeIoPayload.class);
        } catch (Exception parse) {
            return DaemonCommandOutcome.failed("run-node-io: malformed payload: " + message(parse));
        }
        if (payload == null || StringUtils.isBlank(payload.workflowExecutionId())
                || StringUtils.isBlank(payload.nodeId())) {
            return DaemonCommandOutcome.failed("run-node-io: payload needs workflowExecutionId and nodeId");
        }
        String runId = payload.workflowExecutionId().trim();
        String nodeId = payload.nodeId().trim();
        String requestedLogId = StringUtils.trimToNull(payload.logId());
        try {
            List<SandboxLogEntity> entities = RunDetailsSupport.loadRunFamilyLogs(
                    repository, runId, subProcessRegistry, subPiInvocationRepository);
            List<SandboxLogEntity> matched = new ArrayList<>();
            if (entities != null) {
                for (SandboxLogEntity entity : entities) {
                    if (entity != null && RunDetailsSupport.sameNodeId(nodeId, entity.getNodeId())) {
                        matched.add(entity);
                    }
                }
            }
            if (requestedLogId != null && !matched.isEmpty()) {
                List<SandboxLogEntity> exact = new ArrayList<>();
                for (SandboxLogEntity entity : matched) {
                    if (requestedLogId.equals(entity.getId())) {
                        exact.add(entity);
                    }
                }
                if (!exact.isEmpty()) {
                    matched = exact;
                }
            }
            if (matched.isEmpty()) {
                RunDetailsSupport.Tombstone tombstone = RunDetailsSupport.tombstone(jdbcTemplate, runId);
                if (tombstone != null && (entities == null || entities.isEmpty())) {
                    return DaemonCommandOutcome.ok(RunDetailsSupport.purgedBody(objectMapper, runId, tombstone));
                }
            }
            int maxStream = RunDetailsSupport.maxStreamBytes(payload.maxStreamBytes());
            List<SandboxLogWireRow> mapped = RunDetailsSupport.overlayOverrides(
                    runId,
                    rowMapper.toWireRows(matched, SandboxLogRowMapper.FileMode.REF_ONLY),
                    operatorInputOverrideStore,
                    true);
            List<SandboxLogWireRow> rows = new ArrayList<>();
            for (SandboxLogWireRow row : mapped) {
                rows.add(RunDetailsSupport.scrub(redactor, row, true, maxStream));
            }
            ObjectNode body = objectMapper.createObjectNode();
            body.put("status", "OK");
            body.put("workflowExecutionId", runId);
            body.put("nodeId", nodeId);
            boolean truncated = RunDetailsSupport.fit(objectMapper, body, rows);
            body.put("truncated", truncated);
            log.debug("run-node-io.done run={} node={} rows={}", runId, nodeId, rows.size());
            return DaemonCommandOutcome.ok(objectMapper.writeValueAsString(body));
        } catch (Exception ex) {
            log.warn("run-node-io.failed run={} node={}: {}", runId, nodeId, ex.toString());
            return DaemonCommandOutcome.failed("run-node-io failed: " + message(ex));
        }
    }

    private static String message(Throwable t) {
        return t.getMessage() == null ? t.toString() : t.getMessage();
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record NodeIoPayload(String workflowExecutionId, String nodeId, Integer maxStreamBytes, String logId) {
    }
}
