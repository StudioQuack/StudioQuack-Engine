package com.studioquack.sqs.engine;

import com.studioquack.common.dto.flow.BoundaryEventConfig;
import com.studioquack.common.dto.flow.DeploymentInfo;
import com.studioquack.common.dto.flow.EdgeDto;
import com.studioquack.common.dto.flow.InOutValueDto;
import com.studioquack.common.dto.flow.NodeDto;
import com.studioquack.common.dto.flow.ParameterDto;
import com.studioquack.common.dto.flow.ProcessContextRef;
import com.studioquack.common.dto.flow.TemplateDto;
import com.studioquack.sqs.command.MessageCorrelationService;
import com.studioquack.sqs.command.MessageCorrelationService.MessageCorrelationOutcome;
import com.studioquack.sqs.command.MessageCorrelationService.SqEventType;
import com.studioquack.sqs.command.MessageCorrelationService.WebhookEventOutcome;
import com.studioquack.sqs.command.MessageCorrelationService.WebhookEventRequest;
import com.studioquack.sqs.command.store.DeployedArtifactStore;
import com.studioquack.sqs.engine.runtime.EngineVariableNames;
import com.studioquack.sqs.execution.context.ExecutionContext;
import com.studioquack.sqs.execution.store.ExecutionContextStore;
import org.activiti.engine.runtime.ProcessInstance;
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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Context expressions on a receiver correlation key resolve from the sealed run context
 * and pin only a scalar token. A non-scalar, unresolved, over-long, or control-character
 * result pins nothing — including the raw expression text.
 */
@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:sqs-msg-corr-expr-test;DB_CLOSE_DELAY=-1;DB_CLOSE_ON_EXIT=FALSE",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.flyway.enabled=false",
        "otel.sdk.disabled=true"
})
@ActiveProfiles("base")
class MessageReceiverCorrelationListenerExpressionTest {

    private static final String WA_EXPR = "$(@waSend.output.data.contacts(0).wa_id)";
    private static final String PHONE_1 = "905555555555";
    private static final String PHONE_2 = "5555556666";

    @Autowired
    private WorkflowDeploymentService deploymentService;
    @Autowired
    private SqsEngine sqsEngine;
    @Autowired
    private MessageCorrelationService correlationService;
    @Autowired
    private ExecutionContextStore contextStore;
    @Autowired
    private DeployedArtifactStore artifactStore;

    @Test
    void node_output_expression_wakes_only_the_matching_boundary_instance() {
        String workflowId = id("bnd");
        String messageName = id("bm");
        String businessKey1 = UUID.randomUUID().toString();
        String businessKey2 = UUID.randomUUID().toString();
        seedNodeOutput(businessKey1, "waSend", "waSend", "output", waContacts(PHONE_1));
        seedNodeOutput(businessKey2, "waSend", "waSend", "output", waContacts(PHONE_2));

        WorkflowGraph graph = boundaryGraph(workflowId, messageName, WA_EXPR);
        DeploymentInfo info = deploymentService.deploy(graph, null, true);
        ProcessInstance first = start(graph, info, businessKey1);
        ProcessInstance second = start(graph, info, businessKey2);

        assertEquals(PHONE_1, pinned(first.getId(), messageName));
        assertEquals(PHONE_2, pinned(second.getId(), messageName));
        assertTrue(parkedOn(first, "node_userN"));
        assertTrue(parkedOn(second, "node_userN"));

        MessageCorrelationOutcome outcome = correlationService.correlate(messageName, PHONE_1, null);
        assertTrue(outcome.correlated(), "905555555555 wakes only the first instance");
        assertTrue(parkedOn(first, "node_handlerN"));
        assertFalse(parkedOn(first, "node_userN"));
        assertTrue(parkedOn(second, "node_userN"), "5555556666 stays parked");

        WebhookEventOutcome webhook = correlationService.correlateWebhook(new WebhookEventRequest(
                SqEventType.BOUNDARY_MESSAGE, workflowId, "userN", PHONE_2, messageName, Map.of()));
        assertTrue(webhook.correlated());
        assertEquals(second.getId(), webhook.processInstanceId());
        assertTrue(parkedOn(second, "node_handlerN"));
        assertFalse(parkedOn(second, "node_userN"));
    }

    @Test
    void bare_ref_and_scoped_globals_resolve() {
        String fromPhone = "15550001111";
        String supportPhone = "15550002222";
        String escalationPhone = "15550003333";

        String bareMessage = id("bare");
        String bareKey = UUID.randomUUID().toString();
        seedNodeOutput(bareKey, "waListen", "waListen", "output", Map.of("from", fromPhone));
        ProcessInstance bare = startCatch(id("bareWf"), bareKey, bareMessage,
                "@waListen.output.from", null, null);
        assertEquals(fromPhone, pinned(bare.getId(), bareMessage));

        String wfMessage = id("wf");
        String wfKey = UUID.randomUUID().toString();
        seedVariables(wfKey, Map.of("supportPhone", supportPhone), null);
        ProcessInstance wf = startCatch(id("wfWf"), wfKey, wfMessage, "$(wf.supportPhone)", null, null);
        assertEquals(supportPhone, pinned(wf.getId(), wfMessage));

        String projectMessage = id("prj");
        String projectKey = UUID.randomUUID().toString();
        seedVariables(projectKey, null, Map.of("escalationPhone", escalationPhone));
        ProcessInstance project = startCatch(id("prjWf"), projectKey, projectMessage,
                "$(project.escalationPhone)", null, null);
        assertEquals(escalationPhone, pinned(project.getId(), projectMessage));

        String bareGlobalMessage = id("wg");
        String bareGlobalKey = UUID.randomUUID().toString();
        seedVariables(bareGlobalKey, Map.of("supportPhone", supportPhone),
                Map.of("escalationPhone", escalationPhone));
        ProcessInstance bareGlobal = startCatch(id("wgWf"), bareGlobalKey, bareGlobalMessage,
                "Workflow_Globals.supportPhone", null, null);
        assertEquals(supportPhone, pinned(bareGlobal.getId(), bareGlobalMessage));

        String bareProjectMessage = id("pg");
        String bareProjectKey = UUID.randomUUID().toString();
        seedVariables(bareProjectKey, null, Map.of("escalationPhone", escalationPhone));
        ProcessInstance bareProject = startCatch(id("pgWf"), bareProjectKey, bareProjectMessage,
                "Project_Globals.escalationPhone", null, null);
        assertEquals(escalationPhone, pinned(bareProject.getId(), bareProjectMessage));
    }

    @Test
    void business_key_expression_resolves_when_correlation_key_is_blank() {
        String supportPhone = "15550004444";
        String messageName = id("bkexpr");
        String businessKey = UUID.randomUUID().toString();
        seedVariables(businessKey, Map.of("supportPhone", supportPhone), null);
        ProcessInstance instance = startCatch(id("bkWf"), businessKey, messageName,
                null, "$(wf.supportPhone)", null);
        assertEquals(supportPhone, pinned(instance.getId(), messageName));
        assertTrue(correlationService.correlate(messageName, supportPhone, null).correlated());
    }

    @Test
    void empty_seed_hydrates_nodes_and_globals_from_the_deploy_store() {
        String phone = PHONE_1;
        String supportPhone = "15550002222";

        String nodeMessage = id("hydNode");
        String nodeKey = UUID.randomUUID().toString();
        String nodeWorkflow = id("hydNodeWf");
        seedOutputRowOnly(nodeKey, "waSend", "output", waContacts(phone));
        ProcessInstance nodeRun = startCatchWithDeployStore(nodeWorkflow, nodeKey, nodeMessage,
                WA_EXPR, null, shortCodeNode("waSend", "waSend"),
                Map.of("supportPhone", supportPhone), Map.of());
        assertEquals(phone, pinned(nodeRun.getId(), nodeMessage));

        String globalMessage = id("hydWf");
        String globalKey = UUID.randomUUID().toString();
        ProcessInstance globalRun = startCatchWithDeployStore(id("hydWfWf"), globalKey, globalMessage,
                "$(wf.supportPhone)", null, null,
                Map.of("supportPhone", supportPhone), Map.of("escalationPhone", "15550003333"));
        assertEquals(supportPhone, pinned(globalRun.getId(), globalMessage));

        String projectMessage = id("hydPrj");
        String projectKey = UUID.randomUUID().toString();
        ProcessInstance projectRun = startCatchWithDeployStore(id("hydPrjWf"), projectKey, projectMessage,
                "$(project.escalationPhone)", null, null,
                Map.of(), Map.of("escalationPhone", "15550003333"));
        assertEquals("15550003333", pinned(projectRun.getId(), projectMessage));
    }

    @Test
    void non_scalar_resolution_pins_nothing() {
        String messageName = id("map");
        String businessKey = UUID.randomUUID().toString();
        String raw = "$(@waSend.output)";
        seedNodeOutput(businessKey, "waSend", "waSend", "output", Map.of("data", Map.of("wa_id", PHONE_1)));
        ProcessInstance instance = startCatch(id("mapWf"), businessKey, messageName, raw, null, null);
        assertNothingPinned(instance, messageName, raw);
        assertFalse(correlationService.correlate(messageName, raw, null).correlated());
        assertTrue(parkedOn(instance, "node_msgN"));
    }

    @Test
    void unresolved_expression_does_not_pin_the_literal() {
        String messageName = id("miss");
        String businessKey = UUID.randomUUID().toString();
        String raw = "$(@missing.output.foo)";
        ProcessInstance instance = startCatch(id("missWf"), businessKey, messageName, raw, null, null);
        assertNothingPinned(instance, messageName, raw);
        assertFalse(correlationService.correlate(messageName, raw, null).correlated());
        assertTrue(parkedOn(instance, "node_msgN"));
        assertNotNull(sqsEngine.findMessageEventExecution(businessKey, messageName),
                "the catch stays parked for businessKey correlation");
    }

    @Test
    void overlong_and_control_character_values_are_rejected() {
        String longValue = "a".repeat(257);
        String longMessage = id("long");
        String longKey = UUID.randomUUID().toString();
        seedNodeOutput(longKey, "waSend", "waSend", "output", waContacts(longValue));
        ProcessInstance longRun = startCatch(id("longWf"), longKey, longMessage, WA_EXPR, null, null);
        assertNothingPinned(longRun, longMessage, longValue);
        assertTrue(parkedOn(longRun, "node_msgN"));

        String controlValue = "90555\u00015555";
        String controlMessage = id("ctrl");
        String controlKey = UUID.randomUUID().toString();
        seedNodeOutput(controlKey, "waSend", "waSend", "output", waContacts(controlValue));
        ProcessInstance controlRun = startCatch(id("ctrlWf"), controlKey, controlMessage, WA_EXPR, null, null);
        assertNothingPinned(controlRun, controlMessage, controlValue);
        assertNull(pinned(controlRun.getId(), controlMessage));
    }

    @Test
    void literal_and_juel_variable_still_pin() {
        String literal = "order-42";
        String literalMessage = id("lit");
        String literalKey = UUID.randomUUID().toString();
        ProcessInstance literalRun = startCatch(id("litWf"), literalKey, literalMessage, literal, null, null);
        assertEquals(literal, pinned(literalRun.getId(), literalMessage));
        assertTrue(correlationService.correlate(literalMessage, literal, null).correlated());

        String juelMessage = id("juel");
        String juelKey = UUID.randomUUID().toString();
        ProcessInstance juelRun = startCatch(id("juelWf"), juelKey, juelMessage,
                "${orderId}", null, Map.of("orderId", "ORD-77"));
        assertEquals("ORD-77", pinned(juelRun.getId(), juelMessage));
        assertTrue(correlationService.correlate(juelMessage, "ORD-77", null).correlated());
    }

    @Test
    void subscription_override_wins_over_a_context_expression() {
        String messageName = id("ovr");
        String businessKey = UUID.randomUUID().toString();
        String mapped = "MAPPED-" + UUID.randomUUID();
        seedNodeOutput(businessKey, "waSend", "waSend", "output", waContacts(PHONE_1));
        seedSubscriptionOverride(businessKey, "msgN", mapped);
        ProcessInstance instance = startCatch(id("ovrWf"), businessKey, messageName, WA_EXPR, null, null);
        assertEquals(mapped, pinned(instance.getId(), messageName));
        assertFalse(correlationService.correlate(messageName, PHONE_1, null).correlated());
        assertTrue(parkedOn(instance, "node_msgN"));
        assertTrue(correlationService.correlate(messageName, mapped, null).correlated());
    }

    // ---- fixtures --------------------------------------------------------------------------

    private ProcessInstance start(WorkflowGraph graph, DeploymentInfo info, String businessKey) {
        ProcessInstance instance = deploymentService.startProcessInstance(graph, info, businessKey, null, true);
        assertNotNull(instance, "process started");
        return instance;
    }

    private ProcessInstance startCatch(String workflowId, String businessKey, String messageName,
                                       String correlationKey, String businessKeyExpression,
                                       Map<String, Object> startVars) {
        WorkflowGraph graph = catchGraph(workflowId, messageName, correlationKey, businessKeyExpression);
        ProcessInstance instance = deploymentService.deployAndStart(graph, null, businessKey, startVars, true);
        assertNotNull(instance, "catch flow started");
        return instance;
    }

    /**
     * Deploys the catch, then stores the graph (plus an optional producer node) and variable
     * scopes before start. The run's seed row has no nodes, so the listener must hydrate.
     */
    private ProcessInstance startCatchWithDeployStore(String workflowId, String businessKey, String messageName,
                                                      String correlationKey, String businessKeyExpression,
                                                      NodeDto extraNode, Map<String, Object> globalParams,
                                                      Map<String, Object> projectVariables) {
        WorkflowGraph graph = catchGraph(workflowId, messageName, correlationKey, businessKeyExpression);
        DeploymentInfo info = deploymentService.deploy(graph, null, true);
        assertNotNull(info, "catch flow deployed");
        List<NodeDto> stored = new ArrayList<>(graph.nodes());
        if (extraNode != null) {
            stored.add(extraNode);
        }
        artifactStore.saveDefinition(workflowId, "1", info);
        artifactStore.saveDeployedGraph(workflowId, stored, graph.edges());
        artifactStore.saveDeployVariables(workflowId, globalParams, projectVariables);
        return start(graph, info, businessKey);
    }

    private void seedNodeOutput(String businessKey, String nodeId, String shortCode, String port, Object value) {
        ExecutionContext ctx = new ExecutionContext();
        ctx.setWorkflowExecutionId(businessKey);
        ctx.setCurrentNodeId("seed");
        ctx.setNodes(List.of(shortCodeNode(nodeId, shortCode)));
        ProcessContextRef ref = contextStore.snapshot(ctx, null);
        contextStore.saveOutputs(ref, List.of(outputRow(nodeId, port, value)));
    }

    private void seedVariables(String businessKey, Map<String, Object> workflowVariables,
                               Map<String, Object> projectVariables) {
        ExecutionContext ctx = new ExecutionContext();
        ctx.setWorkflowExecutionId(businessKey);
        ctx.setCurrentNodeId("seed");
        ctx.setNodes(List.of(shortCodeNode("seedNode", "seedNode")));
        ctx.setWorkflowVariables(workflowVariables);
        ctx.setProjectVariables(projectVariables);
        contextStore.snapshot(ctx, null);
    }

    /** Output row only — the seed blob has no graph, so resolution depends on the deploy store. */
    private void seedOutputRowOnly(String businessKey, String nodeId, String port, Object value) {
        ExecutionContext ctx = new ExecutionContext();
        ctx.setWorkflowExecutionId(businessKey);
        ctx.setCurrentNodeId("seed");
        ProcessContextRef ref = contextStore.snapshot(ctx, null);
        contextStore.saveOutputs(ref, List.of(outputRow(nodeId, port, value)));
    }

    private void seedSubscriptionOverride(String businessKey, String catchNodeId, String correlationKey) {
        ExecutionContext ctx = new ExecutionContext();
        ctx.setWorkflowExecutionId(businessKey);
        ctx.setCurrentNodeId("upstream-" + UUID.randomUUID());
        ProcessContextRef ref = contextStore.snapshot(ctx, null);
        InOutValueDto row = new InOutValueDto();
        row.setNodeId(ctx.getCurrentNodeId());
        row.setPortId("serviceOutput");
        row.setPortValue("serviceOutput");
        row.setTargetNodeId(catchNodeId);
        row.setTargetPortValue("subscription");
        row.setValue(Map.of("correlationKey", correlationKey));
        contextStore.saveOutputs(ref, List.of(row));
    }

    private static InOutValueDto outputRow(String nodeId, String port, Object value) {
        InOutValueDto row = new InOutValueDto();
        row.setNodeId(nodeId);
        row.setPortId(port);
        row.setPortValue(port);
        row.setValue(value);
        return row;
    }

    private static Map<String, Object> waContacts(String waId) {
        Map<String, Object> contact = new LinkedHashMap<>();
        contact.put("wa_id", waId);
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("contacts", List.of(contact));
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("data", data);
        return root;
    }

    private WorkflowGraph boundaryGraph(String workflowId, String messageName, String correlationKey) {
        NodeDto start = node("startN", "start.event", "start");
        NodeDto userTask = node("userN", "user.task", null);
        BoundaryEventConfig boundary = BoundaryEventConfig.message(messageName, correlationKey);
        boundary.setId("b1");
        boundary.setInterrupting(true);
        boundary.setTargetNodeId("handlerN");
        userTask.getData().setBoundaryEventConfigs(List.of(boundary));
        NodeDto handler = node("handlerN", "user.task", null);
        NodeDto end = node("endN", "end.event", "end");
        return new WorkflowGraph(workflowId, "Expr Boundary", "1",
                List.of(start, userTask, handler, end),
                List.of(edge("startN", "userN"), edge("userN", "endN"), edge("handlerN", "endN")));
    }

    private WorkflowGraph catchGraph(String workflowId, String messageName,
                                     String correlationKey, String businessKeyExpression) {
        NodeDto start = node("startN", "start.event", "start");
        NodeDto message = node("msgN", "message.intermediate.catch.event", null);
        List<ParameterDto> params = new ArrayList<>();
        params.add(param("name", messageName));
        if (correlationKey != null) {
            params.add(param("correlationKey", correlationKey));
        }
        if (businessKeyExpression != null) {
            params.add(param("businessKeyExpression", businessKeyExpression));
        }
        message.getData().setConfigurationParameters(params);
        NodeDto task = node("taskN", "user.task", null);
        NodeDto end = node("endN", "end.event", "end");
        return new WorkflowGraph(workflowId, "Expr Catch", "1",
                List.of(start, message, task, end),
                List.of(edge("startN", "msgN"), edge("msgN", "taskN"), edge("taskN", "endN")));
    }

    private void assertNothingPinned(ProcessInstance instance, String messageName, String forbidden) {
        assertNull(pinned(instance.getId(), messageName), "refused correlation key must not be pinned");
        boolean leaked = sqsEngine.historicVariables(instance.getId()).list().stream()
                .anyMatch(v -> forbidden.equals(v.getValue()));
        assertFalse(leaked, "the raw expression or rejected value must not be stored");
    }

    private String pinned(String processInstanceId, String messageName) {
        String varName = EngineVariableNames.messageCorrelationVariableName(messageName);
        return sqsEngine.historicVariables(processInstanceId).list().stream()
                .filter(v -> varName.equals(v.getVariableName()) && v.getValue() != null)
                .map(v -> v.getValue().toString())
                .findFirst()
                .orElse(null);
    }

    private boolean parkedOn(ProcessInstance instance, String activityId) {
        return sqsEngine.executions()
                .processInstanceId(instance.getId())
                .activityId(activityId)
                .count() > 0;
    }

    private static NodeDto shortCodeNode(String id, String shortCode) {
        NodeDto node = new NodeDto();
        node.setId(id);
        TemplateDto data = new TemplateDto();
        data.setNodeShortCode(shortCode);
        data.setLabel(shortCode);
        node.setData(data);
        return node;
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

    private static ParameterDto param(String shortCode, String value) {
        ParameterDto parameter = new ParameterDto();
        parameter.setShortCode(shortCode);
        parameter.setValue(value);
        return parameter;
    }

    private static EdgeDto edge(String source, String target) {
        EdgeDto edge = new EdgeDto();
        edge.setId("e_" + source + "_" + target);
        edge.setSource(source);
        edge.setTarget(target);
        return edge;
    }

    private static String id(String prefix) {
        return prefix + "-" + UUID.randomUUID();
    }
}
