package com.studioquack.sqs.command;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.channel.command.DaemonCommand;
import com.studioquack.sqs.channel.command.DaemonCommandOutcome;
import com.studioquack.sqs.sandbox.redactor.Redactor;
import com.studioquack.sqs.status.log.SandboxLogRepository;
import com.studioquack.sqs.status.log.SandboxLogRowMapper;
import com.studioquack.sqs.status.log.SandboxLogWireRow;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.BadSqlGrammarException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class RunDetailsCommandHandlerTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void includeIoFalse_stripsPayloadsAndStreams() throws Exception {
        SandboxLogRowMapper rowMapper = mock(SandboxLogRowMapper.class);
        when(rowMapper.toWireRows(anyList(), eq(SandboxLogRowMapper.FileMode.REF_ONLY))).thenReturn(List.of(
                new SandboxLogWireRow("n1", "Step", "COMPLETED", 0, 4L, "python", "c1",
                        "stdout-secret", "stderr-secret", null, "input-secret", "output-secret",
                        "applied-secret", null, null, null, null)));
        SandboxLogRepository repository = mock(SandboxLogRepository.class);
        when(repository.findByWorkflowExecutionIdOrderByCdateAsc("run-1")).thenReturn(List.of());

        DaemonCommandOutcome outcome = handler(repository, rowMapper, null).handle(new DaemonCommand(
                "c1", RunDetailsCommandHandler.TYPE, null,
                "{\"workflowExecutionId\":\"run-1\",\"includeIo\":false}"));

        assertThat(outcome.succeeded()).isTrue();
        JsonNode body = mapper.readTree(outcome.output());
        assertThat(body.path("status").asText()).isEqualTo("OK");
        assertThat(body.path("includeIo").asBoolean()).isFalse();
        JsonNode row = body.path("rows").get(0);
        assertThat(row.path("nodeId").asText()).isEqualTo("n1");
        assertThat(row.has("stdout")).isFalse();
        assertThat(row.has("stderr")).isFalse();
        assertThat(row.has("input")).isFalse();
        assertThat(row.has("output")).isFalse();
        assertThat(row.has("appliedInputs")).isFalse();
        assertThat(outcome.output()).doesNotContain("input-secret", "stdout-secret", "applied-secret");
    }

    @Test
    void redactorScrubsSecretLiterals() throws Exception {
        SandboxLogRowMapper rowMapper = mock(SandboxLogRowMapper.class);
        when(rowMapper.toWireRows(anyList(), any())).thenReturn(List.of(
                new SandboxLogWireRow("n1", "Step", "COMPLETED", 0, 1L, "python", null,
                        "saw sqk_abcDEF123456 in the log", null, null, null, null, null,
                        null, null, null, null)));
        SandboxLogRepository repository = mock(SandboxLogRepository.class);
        when(repository.findByWorkflowExecutionIdOrderByCdateAsc("run-1")).thenReturn(List.of());

        DaemonCommandOutcome outcome = handler(repository, rowMapper, null).handle(new DaemonCommand(
                "c1", RunDetailsCommandHandler.TYPE, null, "{\"workflowExecutionId\":\"run-1\"}"));

        assertThat(outcome.succeeded()).isTrue();
        assertThat(outcome.output()).contains("[redacted-api-key]");
        assertThat(outcome.output()).doesNotContain("sqk_abcDEF123456");
    }

    @Test
    void purgedByRetention_whenTombstoneExistsAndRowsAreGone() throws Exception {
        SandboxLogRepository repository = mock(SandboxLogRepository.class);
        when(repository.findByWorkflowExecutionIdOrderByCdateAsc("run-1")).thenReturn(List.of());
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        when(jdbc.queryForList(any(String.class), eq("run-1"))).thenReturn(List.of(
                Map.of("purged_at", "2026-11-01T00:00:00Z", "reason", "workflow retention 7d")));

        DaemonCommandOutcome outcome = handler(repository, mock(SandboxLogRowMapper.class), jdbc).handle(
                new DaemonCommand("c1", RunDetailsCommandHandler.TYPE, null,
                        "{\"workflowExecutionId\":\"run-1\"}"));

        assertThat(outcome.succeeded()).isTrue();
        JsonNode body = mapper.readTree(outcome.output());
        assertThat(body.path("status").asText()).isEqualTo("PURGED_BY_RETENTION");
        assertThat(body.path("purgedAt").asText()).isEqualTo("2026-11-01T00:00:00Z");
        assertThat(body.path("policySummary").asText()).isEqualTo("workflow retention 7d");
        assertThat(body.has("rows")).isFalse();
    }

    @Test
    void missingTombstoneTable_returnsEmptyOk() throws Exception {
        SandboxLogRepository repository = mock(SandboxLogRepository.class);
        when(repository.findByWorkflowExecutionIdOrderByCdateAsc("run-1")).thenReturn(List.of());
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        when(jdbc.queryForList(any(String.class), eq("run-1"))).thenThrow(
                new BadSqlGrammarException("query", "SELECT", new SQLException("no such table")));

        DaemonCommandOutcome outcome = handler(repository, mock(SandboxLogRowMapper.class), jdbc).handle(
                new DaemonCommand("c1", RunDetailsCommandHandler.TYPE, null,
                        "{\"workflowExecutionId\":\"run-1\"}"));

        assertThat(outcome.succeeded()).isTrue();
        JsonNode body = mapper.readTree(outcome.output());
        assertThat(body.path("status").asText()).isEqualTo("OK");
        assertThat(body.path("rows")).isEmpty();
    }

    @Test
    void pageSizeIsCappedAtFifty() throws Exception {
        List<SandboxLogWireRow> rows = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            rows.add(new SandboxLogWireRow("n" + i, "Step", "COMPLETED", 0, 1L, "python", null,
                    null, null, null, null, null, null, null, null, null, null));
        }
        SandboxLogRowMapper rowMapper = mock(SandboxLogRowMapper.class);
        when(rowMapper.toWireRows(anyList(), any())).thenReturn(rows);
        SandboxLogRepository repository = mock(SandboxLogRepository.class);
        when(repository.findByWorkflowExecutionIdOrderByCdateAsc("run-1")).thenReturn(List.of());

        DaemonCommandOutcome outcome = handler(repository, rowMapper, null).handle(new DaemonCommand(
                "c1", RunDetailsCommandHandler.TYPE, null,
                "{\"workflowExecutionId\":\"run-1\",\"pageSize\":500}"));

        JsonNode body = mapper.readTree(outcome.output());
        assertThat(body.path("rows").size()).isEqualTo(50);
        assertThat(body.path("pageSize").asInt()).isEqualTo(50);
        assertThat(body.path("truncated").asBoolean()).isTrue();
    }

    private RunDetailsCommandHandler handler(SandboxLogRepository repository,
                                             SandboxLogRowMapper rowMapper,
                                             JdbcTemplate jdbc) {
        return new RunDetailsCommandHandler(mapper, repository, rowMapper, new Redactor(), jdbc);
    }
}
