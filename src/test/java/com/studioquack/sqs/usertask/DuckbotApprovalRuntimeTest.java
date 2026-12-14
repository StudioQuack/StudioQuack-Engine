package com.studioquack.sqs.usertask;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.common.dto.flow.EdgeDataDto;
import com.studioquack.common.dto.flow.EdgeDto;
import com.studioquack.common.dto.flow.InOutValueDto;
import com.studioquack.common.dto.flow.NodeDto;
import com.studioquack.common.dto.flow.ParameterDto;
import com.studioquack.common.dto.flow.ProcessContextRef;
import com.studioquack.common.dto.flow.TemplateDto;
import com.studioquack.common.dto.webhook.EngineApiKeyScope;
import com.studioquack.common.dto.webhook.WebhookKeyFormat;
import com.studioquack.common.dto.webhook.WebhookKeyRefHelper;
import com.studioquack.sqs.channel.command.DaemonCommand;
import com.studioquack.sqs.channel.command.DaemonCommandOutcome;
import com.studioquack.sqs.command.CorrelateMessageCommandHandler;
import com.studioquack.sqs.command.MessageCorrelationService;
import com.studioquack.sqs.command.MessageCorrelationService.MessageCorrelationOutcome;
import com.studioquack.sqs.command.MessageCorrelationService.UserTaskDecision;
import com.studioquack.sqs.engine.SqsEngine;
import com.studioquack.sqs.engine.WorkflowDeploymentService;
import com.studioquack.sqs.engine.WorkflowGraph;
import com.studioquack.sqs.engine.runtime.EngineVariableNames;
import com.studioquack.sqs.execution.context.ExecutionContext;
import com.studioquack.sqs.execution.store.ExecutionContextStore;
import com.studioquack.sqs.webhook.DaemonWebhookKeyStore;
import org.activiti.engine.runtime.ProcessInstance;
import org.activiti.engine.task.Task;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:sqs-duckbot-approval-test;DB_CLOSE_DELAY=-1;DB_CLOSE_ON_EXIT=FALSE",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.flyway.enabled=false",
        "otel.sdk.disabled=true",
        "sqs.channel.enabled=false"
})
@ActiveProfiles("base")
class DuckbotApprovalRuntimeTest {

    @Autowired
    private WorkflowDeploymentService deploymentService;
    @Autowired
    private SqsEngine sqsEngine;
    @Autowired
    private ExecutionContextStore contextStore;
    @Autowired
    private UserTaskApprovalReporter reporter;
    @Autowired
    private MessageCorrelationService correlationService;
    @Autowired
    private CorrelateMessageCommandHandler handler;
    @Autowired
    private DaemonWebhookKeyStore webhookKeyStore;
    @Autowired
    private ObjectMapper mapper;

    @Test
    void parked_task_is_a_duckbot_approval_and_reconcile_announces_that_path() throws Exception {
        String businessKey = UUID.randomUUID().toString();
        Task task = startLinear("duckPark-" + UUID.randomUUID(), businessKey, approvalNode(false), null);

        assertEquals("duckbot.approval", task.getCategory());
        assertNotNull(sqsEngine.findUserTask(businessKey, "approveN"));
        waitSettled(task.getId());

        Map<String, Object> report = reporter.buildReport(parked(task, businessKey));
        assertEquals("duckbot.approval", report.get("bpmnType"));
        assertEquals("Parameters subject", report.get("subject"));
        assertEquals("Parameters message", report.get("message"));
        assertEquals("/duckbot-approvals", ChannelUserTaskApprovalSink.approvalPath(report));

        reporter.forgetSettled(task.getId());
        reporter.reconcile();
        waitSettled(task.getId());
        Map<String, Object> again = reporter.buildReport(parked(task, businessKey));
        assertEquals("duckbot.approval", again.get("bpmnType"));
        assertEquals("/duckbot-approvals", ChannelUserTaskApprovalSink.approvalPath(again));
    }

    @Test
    void input_port_subject_and_message_override_parameters_and_keep_values() {
        Map<String, Object> values = new LinkedHashMap<>();
        values.put("order_id", "ORD-1");
        values.put("subject", "Inside values");
        values.put("message", "Inside message");
        Map<String, Object> message = new LinkedHashMap<>();
        message.put("subject", "From the port");
        message.put("message", "Port body");
        message.put(UserTaskIo.VALUES_FIELD, values);

        String businessKey = UUID.randomUUID().toString();
        Task task = startLinear("duckOverride-" + UUID.randomUUID(), businessKey, approvalNode(false), message);
        Map<String, Object> report = reporter.buildReport(parked(task, businessKey));

        assertEquals("From the port", report.get("subject"));
        assertEquals("Port body", report.get("message"));
        assertEquals("ORD-1", ((Map<?, ?>) report.get("values")).get("order_id"));
        assertEquals("Inside values", ((Map<?, ?>) report.get("values")).get("subject"));
        assertEquals("Inside message", ((Map<?, ?>) report.get("values")).get("message"));
    }

    @Test
    void blank_input_text_keeps_the_parameter_and_values_subject_overrides_when_top_level_is_blank() {
        Map<String, Object> blankTop = new LinkedHashMap<>();
        blankTop.put("subject", "  ");
        blankTop.put("message", "");
        blankTop.put(UserTaskIo.VALUES_FIELD, Map.of("order_id", "ORD-2"));
        String blankKey = UUID.randomUUID().toString();
        Task blank = startLinear("duckBlank-" + UUID.randomUUID(), blankKey, approvalNode(false), blankTop);
        Map<String, Object> blankReport = reporter.buildReport(parked(blank, blankKey));
        assertEquals("Parameters subject", blankReport.get("subject"));
        assertEquals("Parameters message", blankReport.get("message"));
        assertEquals("ORD-2", ((Map<?, ?>) blankReport.get("values")).get("order_id"));

        Map<String, Object> fromValues = new LinkedHashMap<>();
        fromValues.put(UserTaskIo.VALUES_FIELD, Map.of("subject", "Values heading", "message", "Values body", "n", 1));
        String valuesKey = UUID.randomUUID().toString();
        Task valuesTask = startLinear("duckValues-" + UUID.randomUUID(), valuesKey, approvalNode(false), fromValues);
        Map<String, Object> valuesReport = reporter.buildReport(parked(valuesTask, valuesKey));
        assertEquals("Values heading", valuesReport.get("subject"));
        assertEquals("Values body", valuesReport.get("message"));
        assertEquals(1, ((Map<?, ?>) valuesReport.get("values")).get("n"));
    }

    @Test
    void missing_subject_falls_back_to_the_node_label_then_the_default() {
        String businessKey = UUID.randomUUID().toString();
        NodeDto node = approvalNode(true);
        Task task = startLinear("duckLabel-" + UUID.randomUUID(), businessKey, node, null);
        assertEquals("Review refund", reporter.buildReport(parked(task, businessKey)).get("subject"));

        ParkedUserTask unnamed = new ParkedUserTask(task.getId(), task.getProcessInstanceId(),
                task.getProcessDefinitionId(), task.getTaskDefinitionKey(), "  ", businessKey, task.getCategory());
        assertEquals("Approval requested", reporter.buildReport(unnamed).get("subject"));
    }

    @Test
    void webhook_key_ref_is_reported_and_a_secret_must_match_before_resume() throws Exception {
        DaemonWebhookKeyStore.CreatedKey created = webhookKeyStore.create(
                WebhookKeyFormat.generateRefId(), "approval", EngineApiKeyScope.NODE_SCOPED);
        String workflowId = "duckKey-" + UUID.randomUUID();
        String businessKey = UUID.randomUUID().toString();
        NodeDto approve = approvalNode(false);
        param(approve, "webhook_key", WebhookKeyRefHelper.placeholder(created.refId()));
        ProcessInstance instance = startGateway(workflowId, businessKey, approve);
        Task task = sqsEngine.findUserTask(businessKey, "approveN");
        Map<String, Object> report = reporter.buildReport(parked(task, businessKey));
        assertEquals(created.refId(), report.get("webhookKeyRef"));
        assertEquals("duckbot.approval", report.get("bpmnType"));

        DaemonCommandOutcome rejected = handler.handle(command(Map.of(
                "eventKind", "TASK",
                "activityId", "approveN",
                "workflowId", workflowId,
                "businessKey", businessKey,
                "taskId", task.getId(),
                "variables", Map.of("decision", "approved"),
                "webhookSecret", "not-the-key")));
        assertFalse(rejected.succeeded());
        assertTrue(rejected.error().contains("webhook secret refused"));
        assertNotNull(sqsEngine.findUserTask(businessKey, "approveN"));

        DaemonCommandOutcome accepted = handler.handle(command(Map.of(
                "eventKind", "TASK",
                "activityId", "approveN",
                "workflowId", workflowId,
                "businessKey", businessKey,
                "taskId", task.getId(),
                "variables", Map.of("decision", "approved"),
                "webhookSecret", created.rawKey())));
        assertTrue(accepted.succeeded(), accepted.error());
        assertFalse(sqsEngine.isProcessInstanceActive(instance.getId()));
        assertTrue(finished(instance.getId()).contains("node_approvedN"));
        assertDecision(businessKey, "approved");
    }

    @Test
    void in_app_decision_without_a_webhook_secret_resumes_through_the_gateway() {
        String workflowId = "duckApp-" + UUID.randomUUID();
        String businessKey = UUID.randomUUID().toString();
        NodeDto approve = approvalNode(false);
        param(approve, "webhook_key", WebhookKeyRefHelper.placeholder("whk_0123456789abcdef01234567"));
        ProcessInstance instance = startGateway(workflowId, businessKey, approve);

        MessageCorrelationOutcome outcome = correlationService.decideUserTask(new UserTaskDecision(
                sqsEngine.findUserTask(businessKey, "approveN").getId(),
                "approveN", workflowId, businessKey, "rejected"));

        assertTrue(outcome.correlated());
        assertFalse(sqsEngine.isProcessInstanceActive(instance.getId()));
        assertTrue(finished(instance.getId()).contains("node_rejectedN"));
        assertFalse(finished(instance.getId()).contains("node_approvedN"));
        assertDecision(businessKey, "rejected");
    }

    private void assertDecision(String businessKey, String decision) {
        List<InOutValueDto> rows = contextStore.collectOutputsByNode(businessKey).get("approveN");
        assertNotNull(rows);
        assertTrue(rows.stream().anyMatch(row ->
                UserTaskIo.TASK_OUTPUT_PORT.equals(row.getPortValue())
                        && Map.of("decision", decision).equals(row.getValue())));
    }

    private Task startLinear(String workflowId, String businessKey, NodeDto approve, Map<String, Object> taskInput) {
        NodeDto start = node("startN", "start.event", "start");
        NodeDto end = node("endN", "end.event", "end");
        WorkflowGraph graph = new WorkflowGraph(workflowId, "Duckbot Approval", "1",
                List.of(start, approve, end),
                List.of(edge("startN", "approveN"), edge("approveN", "endN")));
        deploy(graph, businessKey, taskInput);
        Task task = sqsEngine.findUserTask(businessKey, "approveN");
        assertNotNull(task);
        return task;
    }

    private ProcessInstance startGateway(String workflowId, String businessKey, NodeDto approve) {
        approve.getData().setNodeShortCode("approveN");
        NodeDto start = node("startN", "start.event", "start");
        NodeDto gateway = UserTaskFixtures.withInputPort(node("gwN", "exclusive.gateway", null), "in");
        NodeDto approved = node("approvedN", "end.event", "end");
        NodeDto rejected = node("rejectedN", "end.event", "end");
        EdgeDto approveEdge = edge("gwN", "approvedN");
        EdgeDataDto approveData = new EdgeDataDto();
        approveData.setCondition("@approveN.task_output.decision == 'approved'");
        approveEdge.setData(approveData);
        EdgeDto rejectEdge = edge("gwN", "rejectedN");
        EdgeDataDto rejectData = new EdgeDataDto();
        rejectData.setIsDefaultFlow(true);
        rejectEdge.setData(rejectData);
        WorkflowGraph graph = new WorkflowGraph(workflowId, "Duckbot Approval Gateway", "1",
                List.of(start, approve, gateway, approved, rejected),
                List.of(edge("startN", "approveN"),
                        UserTaskFixtures.wire("approveN", UserTaskIo.TASK_OUTPUT_PORT, "gwN", "in"),
                        approveEdge, rejectEdge));
        ProcessInstance instance = deploy(graph, businessKey, null);
        assertNotNull(sqsEngine.findUserTask(businessKey, "approveN"));
        return instance;
    }

    private ProcessInstance deploy(WorkflowGraph graph, String businessKey, Map<String, Object> taskInput) {
        ExecutionContext seed = new ExecutionContext();
        seed.setWorkflowExecutionId(businessKey);
        seed.setNodes(graph.nodes());
        seed.setEdges(graph.edges());
        ProcessContextRef ref = contextStore.snapshot(seed, null);
        if (taskInput != null) {
            InOutValueDto row = new InOutValueDto();
            row.setNodeId("startN");
            row.setPortId("out");
            row.setPortValue("out");
            row.setTargetNodeId("approveN");
            row.setTargetPortId("approveN-in");
            row.setTargetPortValue(UserTaskIo.TASK_INPUT_PORT);
            row.setValue(taskInput);
            contextStore.saveOutputs(ref, List.of(row));
        }
        return deploymentService.deployAndStart(graph, null, businessKey,
                Map.of(EngineVariableNames.STUDIOQUACK_REF, ref), true);
    }

    private NodeDto approvalNode(boolean blankSubject) {
        NodeDto node = UserTaskFixtures.withUserTaskPorts(node("approveN", "duckbot.approval", null));
        node.getData().setLabel("Review refund");
        if (!blankSubject) {
            param(node, "subject", "Parameters subject");
            param(node, "message", "Parameters message");
        }
        return node;
    }

    private static void param(NodeDto node, String shortCode, Object value) {
        ParameterDto param = new ParameterDto();
        param.setShortCode(shortCode);
        param.setValue(value);
        List<ParameterDto> existing = node.getData().getConfigurationParameters();
        List<ParameterDto> merged = existing == null ? new ArrayList<>() : new ArrayList<>(existing);
        merged.add(param);
        node.getData().setConfigurationParameters(merged);
    }

    private static NodeDto node(String id, String bpmnType, String nodeType) {
        TemplateDto template = new TemplateDto();
        template.setBpmnType(bpmnType);
        template.setNodeType(nodeType);
        template.setLabel(id);
        NodeDto node = new NodeDto();
        node.setId(id);
        node.setData(template);
        return node;
    }

    private static EdgeDto edge(String source, String target) {
        EdgeDto edge = new EdgeDto();
        edge.setId("e_" + source + "_" + target);
        edge.setSource(source);
        edge.setTarget(target);
        return edge;
    }

    private static ParkedUserTask parked(Task task, String businessKey) {
        return new ParkedUserTask(task.getId(), task.getProcessInstanceId(), task.getProcessDefinitionId(),
                task.getTaskDefinitionKey(), task.getName(), businessKey, task.getCategory());
    }

    private void waitSettled(String taskId) throws Exception {
        for (int i = 0; i < 50 && !reporter.isSettled(taskId); i++) {
            Thread.sleep(100);
        }
        assertTrue(reporter.isSettled(taskId));
    }

    private DaemonCommand command(Map<String, Object> body) throws Exception {
        return new DaemonCommand("cmd-" + UUID.randomUUID(), CorrelateMessageCommandHandler.TYPE,
                "2026-12-14T00:00:00Z", mapper.writeValueAsString(body));
    }

    private List<String> finished(String processInstanceId) {
        return sqsEngine.historicActivityInstances(processInstanceId).finished().list().stream()
                .map(activity -> activity.getActivityId())
                .toList();
    }
}
