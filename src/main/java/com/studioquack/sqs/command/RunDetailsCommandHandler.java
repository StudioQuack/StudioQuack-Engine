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
 * Serves {@code run-details}: one page of this engine's local {@code sandbox_log} rows for a run.
 * The answer is scrubbed before it leaves the process. When the rows are gone and a retention
 * tombstone names the run, the answer says so instead of looking empty.
 */
@Slf4j
@Component
public class RunDetailsCommandHandler implements DaemonCommandHandler {

    public static final String TYPE = "run-details";

    private final ObjectMapper objectMapper;
    private final SandboxLogRepository repository;
    private final SandboxLogRowMapper rowMapper;
    private final Redactor redactor;
    private final JdbcTemplate jdbcTemplate;
    private final ObjectProvider<SubProcessCompletionRegistry> subProcessRegistry;
    private final SubPiInvocationRepository subPiInvocationRepository;

    @Autowired(required = false)
    private com.studioquack.sqs.execution.store.OperatorInputOverrideStore operatorInputOverrideStore;

    public RunDetailsCommandHandler(ObjectMapper objectMapper,
                                    SandboxLogRepository repository,
                                    SandboxLogRowMapper rowMapper,
                                    Redactor redactor,
                                    JdbcTemplate jdbcTemplate) {
        this(objectMapper, repository, rowMapper, redactor, jdbcTemplate, null, null);
    }

    @Autowired
    public RunDetailsCommandHandler(ObjectMapper objectMapper,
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
        RunDetailsPayload payload;
        try {
            payload = objectMapper.readValue(
                    command.payload() == null ? "{}" : command.payload(), RunDetailsPayload.class);
        } catch (Exception parse) {
            return DaemonCommandOutcome.failed("run-details: malformed payload: " + message(parse));
        }
        if (payload == null || StringUtils.isBlank(payload.workflowExecutionId())) {
            return DaemonCommandOutcome.failed("run-details: payload needs workflowExecutionId");
        }
        String runId = payload.workflowExecutionId().trim();
        try {
            List<SandboxLogEntity> entities = RunDetailsSupport.loadRunFamilyLogs(
                    repository, runId, subProcessRegistry, subPiInvocationRepository);
            if (entities == null || entities.isEmpty()) {
                RunDetailsSupport.Tombstone tombstone = RunDetailsSupport.tombstone(jdbcTemplate, runId);
                if (tombstone != null) {
                    log.debug("run-details.purged run={}", runId);
                    return DaemonCommandOutcome.ok(RunDetailsSupport.purgedBody(objectMapper, runId, tombstone));
                }
            }
            boolean includeIo = RunDetailsSupport.includeIo(payload.includeIo());
            int page = RunDetailsSupport.page(payload.page());
            int pageSize = RunDetailsSupport.pageSize(payload.pageSize());
            int maxStream = RunDetailsSupport.maxStreamBytes(payload.maxStreamBytes());
            List<SandboxLogWireRow> mapped = RunDetailsSupport.overlayOverrides(
                    runId,
                    rowMapper.toWireRows(entities == null ? List.of() : entities, SandboxLogRowMapper.FileMode.REF_ONLY),
                    operatorInputOverrideStore,
                    includeIo);
            boolean more = mapped.size() > (page + 1) * pageSize;
            List<SandboxLogWireRow> pageRows = new ArrayList<>();
            for (SandboxLogWireRow row : RunDetailsSupport.slice(mapped, page, pageSize)) {
                pageRows.add(RunDetailsSupport.scrub(redactor, row, includeIo, maxStream));
            }
            ObjectNode body = objectMapper.createObjectNode();
            body.put("status", "OK");
            body.put("workflowExecutionId", runId);
            body.put("page", page);
            body.put("pageSize", pageSize);
            body.put("includeIo", includeIo);
            boolean truncated = RunDetailsSupport.fit(objectMapper, body, pageRows) || more;
            body.put("truncated", truncated);
            log.debug("run-details.done run={} rows={} includeIo={}", runId, pageRows.size(), includeIo);
            return DaemonCommandOutcome.ok(objectMapper.writeValueAsString(body));
        } catch (Exception ex) {
            log.warn("run-details.failed run={}: {}", runId, ex.toString());
            return DaemonCommandOutcome.failed("run-details failed: " + message(ex));
        }
    }

    private static String message(Throwable t) {
        return t.getMessage() == null ? t.toString() : t.getMessage();
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record RunDetailsPayload(String workflowExecutionId, Boolean includeIo, Integer page,
                             Integer pageSize, Integer maxStreamBytes) {
    }
}
