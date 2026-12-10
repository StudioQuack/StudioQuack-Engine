package com.studioquack.sqs.command;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.channel.command.DaemonCommand;
import com.studioquack.sqs.channel.command.DaemonCommandOutcome;
import com.studioquack.sqs.execution.store.SubPiInvocationEntity;
import com.studioquack.sqs.execution.store.SubPiInvocationRepository;
import com.studioquack.sqs.runtime.SubProcessCompletionRegistry;
import com.studioquack.sqs.sandbox.redactor.Redactor;
import com.studioquack.sqs.status.log.SandboxLogEntity;
import com.studioquack.sqs.status.log.SandboxLogRepository;
import com.studioquack.sqs.status.log.SandboxLogRowMapper;
import com.studioquack.sqs.status.log.SandboxLogWireRow;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.jdbc.BadSqlGrammarException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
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
                Map.of("PURGED_AT", "2026-11-01T00:00:00Z", "RETENTION_SUMMARY", "DAYS:7:SCHEDULED")));

        DaemonCommandOutcome outcome = handler(repository, mock(SandboxLogRowMapper.class), jdbc).handle(
                new DaemonCommand("c1", RunDetailsCommandHandler.TYPE, null,
                        "{\"workflowExecutionId\":\"run-1\"}"));

        assertThat(outcome.succeeded()).isTrue();
        JsonNode body = mapper.readTree(outcome.output());
        assertThat(body.path("status").asText()).isEqualTo("PURGED_BY_RETENTION");
        assertThat(body.path("purgedAt").asText()).isEqualTo("2026-11-01T00:00:00Z");
        assertThat(body.path("policySummary").asText()).isEqualTo("DAYS:7:SCHEDULED");
        assertThat(body.has("rows")).isFalse();
    }

    @Test
    void overlaysOperatorInputOverridesOnLatestFailedRow() throws Exception {
        SandboxLogRepository repository = mock(SandboxLogRepository.class);
        SandboxLogEntity failed = SandboxLogEntity.builder()
                .id("slog_fail").workflowExecutionId("run-1").nodeId("n1")
                .nodeName("Step").status("FAILED").build();
        when(repository.findByWorkflowExecutionIdOrderByCdateAsc("run-1")).thenReturn(List.of(failed));
        com.studioquack.sqs.execution.store.OperatorInputOverrideStore overrides =
                mock(com.studioquack.sqs.execution.store.OperatorInputOverrideStore.class);
        com.studioquack.common.dto.flow.InOutValueDto editedIn = new com.studioquack.common.dto.flow.InOutValueDto();
        editedIn.setPortValue("msg");
        editedIn.setValue("fixed");
        when(overrides.loadOverride("run-1", "n1")).thenReturn(java.util.Optional.of(List.of(editedIn)));
        when(overrides.loadOutputOverride("run-1", "n1")).thenReturn(java.util.Optional.empty());

        RunDetailsCommandHandler detailsHandler = handler(repository, new SandboxLogRowMapper(mapper, null), null);
        org.springframework.test.util.ReflectionTestUtils.setField(
                detailsHandler, "operatorInputOverrideStore", overrides);

        DaemonCommandOutcome outcome = detailsHandler.handle(new DaemonCommand(
                "c5", RunDetailsCommandHandler.TYPE, null,
                "{\"workflowExecutionId\":\"run-1\",\"includeIo\":true}"));

        assertThat(outcome.succeeded()).isTrue();
        JsonNode row = mapper.readTree(outcome.output()).path("rows").get(0);
        assertThat(row.path("editedInput").isArray()).isTrue();
        assertThat(row.path("editedInput").get(0).path("value").asText()).isEqualTo("fixed");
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

    @Test
    void includesFunctionPortSubProcessChildrenAndGrandchildren() throws Exception {
        SubPiInvocationRepository invRepo = mock(SubPiInvocationRepository.class);
        when(invRepo.findByParentExecutionIdOrderByIdAsc("run-parent")).thenReturn(List.of(
                SubPiInvocationEntity.builder()
                        .parentExecutionId("run-parent").childExecutionId("run-mcp")
                        .callerNodeId("agent-1").subPiRootNodeId("mcp-1").build()));
        when(invRepo.findByParentExecutionIdOrderByIdAsc("run-mcp")).thenReturn(List.of(
                SubPiInvocationEntity.builder()
                        .parentExecutionId("run-mcp").childExecutionId("run-nested")
                        .callerNodeId("mcp-1").subPiRootNodeId("nested-1").build()));
        when(invRepo.findByParentExecutionIdOrderByIdAsc("run-nested")).thenReturn(List.of());

        OffsetDateTime t0 = OffsetDateTime.of(2026, 12, 7, 18, 0, 0, 0, ZoneOffset.UTC);
        SandboxLogEntity agentRow = SandboxLogEntity.builder()
                .id("slog_agent").workflowExecutionId("run-parent").nodeId("agent-1")
                .nodeName("AI Agent").status("COMPLETED").cdate(t0).build();
        SandboxLogEntity mcpRow = SandboxLogEntity.builder()
                .id("slog_mcp").workflowExecutionId("run-mcp").nodeId("mcp-1")
                .nodeName("MCP Server").status("COMPLETED").cdate(t0.plusSeconds(1)).build();
        SandboxLogEntity nestedRow = SandboxLogEntity.builder()
                .id("slog_nested").workflowExecutionId("run-nested").nodeId("nested-1")
                .nodeName("Nested Tool").status("COMPLETED").cdate(t0.plusSeconds(2)).build();

        SandboxLogRepository repository = mock(SandboxLogRepository.class);
        when(repository.findByWorkflowExecutionIdInOrderByCdateAsc(
                List.of("run-parent", "run-mcp", "run-nested")))
                .thenReturn(List.of(agentRow, mcpRow, nestedRow));
        SandboxLogRowMapper rowMapper = new SandboxLogRowMapper(mapper, null);

        RunDetailsCommandHandler detailsHandler = new RunDetailsCommandHandler(
                mapper, repository, rowMapper, new Redactor(), null, null, invRepo);
        DaemonCommandOutcome outcome = detailsHandler.handle(new DaemonCommand(
                "c1", RunDetailsCommandHandler.TYPE, null,
                "{\"workflowExecutionId\":\"run-parent\",\"includeIo\":true}"));

        assertThat(outcome.succeeded()).isTrue();
        JsonNode body = mapper.readTree(outcome.output());
        assertThat(body.path("rows").size()).isEqualTo(3);
        assertThat(body.path("rows").get(0).path("nodeId").asText()).isEqualTo("agent-1");
        assertThat(body.path("rows").get(1).path("nodeId").asText()).isEqualTo("mcp-1");
        assertThat(body.path("rows").get(2).path("nodeId").asText()).isEqualTo("nested-1");
    }

    @Test
    void runNodeIo_resolvesFunctionPortChildAndLogId() throws Exception {
        SubProcessCompletionRegistry registry = mock(SubProcessCompletionRegistry.class);
        when(registry.familyRunIds("run-parent")).thenReturn(Set.of("run-parent", "run-mcp"));
        when(registry.directChildRunIds(any())).thenReturn(Set.of());
        @SuppressWarnings("unchecked")
        ObjectProvider<SubProcessCompletionRegistry> regProvider = mock(ObjectProvider.class);
        when(regProvider.getIfAvailable()).thenReturn(registry);

        OffsetDateTime t0 = OffsetDateTime.of(2026, 12, 7, 18, 0, 0, 0, ZoneOffset.UTC);
        SandboxLogEntity started = SandboxLogEntity.builder()
                .id("slog_mcp_start").workflowExecutionId("run-mcp").nodeId("mcp-1")
                .nodeName("MCP Server").status("STARTED").cdate(t0).build();
        SandboxLogEntity call1 = SandboxLogEntity.builder()
                .id("slog_mcp_1").workflowExecutionId("run-mcp").nodeId("mcp-1")
                .nodeName("MCP Server").status("COMPLETED").stdout("list_tools ok")
                .cdate(t0.plusSeconds(1)).build();
        SandboxLogEntity call2 = SandboxLogEntity.builder()
                .id("slog_mcp_2").workflowExecutionId("run-mcp").nodeId("mcp-1")
                .nodeName("MCP Server").status("COMPLETED").stdout("call_tool ok")
                .cdate(t0.plusSeconds(2)).build();

        SandboxLogRepository repository = mock(SandboxLogRepository.class);
        when(repository.findByWorkflowExecutionIdInOrderByCdateAsc(anyCollection()))
                .thenReturn(List.of(started, call1, call2));
        SandboxLogRowMapper rowMapper = new SandboxLogRowMapper(mapper, null);

        RunNodeIoCommandHandler ioHandler = new RunNodeIoCommandHandler(
                mapper, repository, rowMapper, new Redactor(), null, regProvider, null);
        DaemonCommandOutcome outcome = ioHandler.handle(new DaemonCommand(
                "c2", RunNodeIoCommandHandler.TYPE, null,
                "{\"workflowExecutionId\":\"run-parent\",\"nodeId\":\"node_mcp-1\",\"logId\":\"slog_mcp_2\"}"));

        assertThat(outcome.succeeded()).isTrue();
        JsonNode body = mapper.readTree(outcome.output());
        assertThat(body.path("rows").size()).isEqualTo(1);
        assertThat(body.path("rows").get(0).path("logId").asText()).isEqualTo("slog_mcp_2");
        assertThat(body.path("rows").get(0).path("stdout").asText()).isEqualTo("call_tool ok");
        verify(repository).findByWorkflowExecutionIdInOrderByCdateAsc(anyCollection());
    }

    @Test
    void runLogsAndEngineLogs_includeFunctionPortSubProcessChildren() throws Exception {
        SubPiInvocationRepository invRepo = mock(SubPiInvocationRepository.class);
        when(invRepo.findByParentExecutionIdOrderByIdAsc("run-parent")).thenReturn(List.of(
                SubPiInvocationEntity.builder()
                        .parentExecutionId("run-parent").childExecutionId("run-mcp")
                        .callerNodeId("agent-1").subPiRootNodeId("mcp-1").build()));
        when(invRepo.findByParentExecutionIdOrderByIdAsc("run-mcp")).thenReturn(List.of());

        OffsetDateTime t0 = OffsetDateTime.of(2026, 12, 7, 18, 0, 0, 0, ZoneOffset.UTC);
        SandboxLogEntity mcpRow = SandboxLogEntity.builder()
                .id("slog_mcp").workflowExecutionId("run-mcp").nodeId("mcp-1")
                .nodeName("MCP Server").status("COMPLETED").cdate(t0).build();

        SandboxLogRepository repository = mock(SandboxLogRepository.class);
        when(repository.findByWorkflowExecutionIdInOrderByCdateAsc(List.of("run-parent", "run-mcp")))
                .thenReturn(List.of(mcpRow));

        RunLogsCommandHandler runLogsHandler = new RunLogsCommandHandler(
                mapper, repository, new SandboxLogRowMapper(mapper, null), null, invRepo);
        DaemonCommandOutcome logsOut = runLogsHandler.handle(new DaemonCommand(
                "c3", RunLogsCommandHandler.TYPE, null, "{\"workflowExecutionId\":\"run-parent\"}"));
        assertThat(logsOut.succeeded()).isTrue();
        assertThat(mapper.readTree(logsOut.output()).path("rows").get(0).path("nodeId").asText()).isEqualTo("mcp-1");

        EngineLogsCommandHandler engineLogsHandler = new EngineLogsCommandHandler(
                mapper, repository, null, new Redactor(), null, invRepo);
        DaemonCommandOutcome engineOut = engineLogsHandler.handle(new DaemonCommand(
                "c4", EngineLogsCommandHandler.TYPE, null, "{\"workflowExecutionId\":\"run-parent\"}"));
        assertThat(engineOut.succeeded()).isTrue();
        assertThat(mapper.readTree(engineOut.output()).path("rows").get(0).path("nodeId").asText()).isEqualTo("mcp-1");
    }

    private RunDetailsCommandHandler handler(SandboxLogRepository repository,
                                             SandboxLogRowMapper rowMapper,
                                             JdbcTemplate jdbc) {
        return new RunDetailsCommandHandler(mapper, repository, rowMapper, new Redactor(), jdbc);
    }
}
