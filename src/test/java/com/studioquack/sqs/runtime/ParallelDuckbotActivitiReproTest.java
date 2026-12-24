package com.studioquack.sqs.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.common.dto.flow.AgenticInfo;
import com.studioquack.common.dto.flow.ConversationFileRefDto;
import com.studioquack.common.dto.flow.EdgeDataDto;
import com.studioquack.common.dto.flow.EdgeDto;
import com.studioquack.common.dto.flow.EdgeTransformDto;
import com.studioquack.common.dto.flow.NodeDto;
import com.studioquack.common.dto.flow.PortDto;
import com.studioquack.common.dto.flow.ProcessContextRef;
import com.studioquack.common.dto.flow.SchemaDto;
import com.studioquack.common.dto.flow.TemplateDto;
import com.studioquack.common.dto.flow.TemplateScriptDto;
import com.studioquack.common.enums.flow.PortType;
import com.studioquack.sqs.docling.DoclingBackend;
import com.studioquack.sqs.engine.SqsEngine;
import com.studioquack.sqs.engine.WorkflowDeploymentService;
import com.studioquack.sqs.engine.WorkflowGraph;
import com.studioquack.sqs.engine.runtime.EngineVariableNames;
import com.studioquack.sqs.entitlement.EntitlementsHolder;
import com.studioquack.sqs.execution.context.ExecutionContext;
import com.studioquack.sqs.execution.store.ExecutionContextStore;
import com.studioquack.sqs.files.ClientFileStore;
import com.studioquack.sqs.sandbox.SandboxExecutionPort;
import com.studioquack.sqs.sandbox.SandboxJobRequest;
import com.studioquack.sqs.sandbox.SandboxJobResponse;
import org.activiti.engine.runtime.ProcessInstance;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:sqs-par-duckbot-repro;DB_CLOSE_DELAY=-1;DB_CLOSE_ON_EXIT=FALSE",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.flyway.enabled=false",
        "otel.sdk.disabled=true",
        "sqs.channel.enabled=false"
})
@ActiveProfiles("base")
class ParallelDuckbotActivitiReproTest {

    @Autowired private WorkflowDeploymentService deploymentService;
    @Autowired private SqsEngine sqsEngine;
    @Autowired private ExecutionContextStore contextStore;
    @Autowired private ClientFileStore clientFileStore;

    @MockitoBean private SandboxExecutionPort sandboxExecutionPort;
    @MockitoBean private DoclingBackend doclingBackend;
    @MockitoBean private EntitlementsHolder entitlementsHolder;

    private void runCase(String label, boolean includeFullHistory, boolean withFile) throws Exception {
        when(entitlementsHolder.doclingEnabled()).thenReturn(true);
        when(doclingBackend.convert(any(), any(), any(), any(), any())).thenReturn("# PDF Body");
        when(doclingBackend.convert(any(), any(), any(), any())).thenReturn("# PDF Body");

        List<SandboxJobRequest> captured = new CopyOnWriteArrayList<>();
        when(sandboxExecutionPort.execute(any())).thenAnswer(inv -> {
            SandboxJobRequest req = inv.getArgument(0);
            captured.add(req);
            return SandboxJobResponse.success(0, "", "",
                    Map.of("main_output", Map.of("final_answer", "done", "output_files", List.of(), "voices", List.of())),
                    5L, "ctr-test");
        });

        String businessKey = UUID.randomUUID().toString();
        String fileId = withFile ? clientFileStore.store(ClientFileStore.SCOPE_RUN, businessKey,
                "doc.pdf", "application/pdf", "pdfbytes".getBytes(StandardCharsets.UTF_8)) : null;

        NodeDto start = duckbotStart("startN");
        NodeDto docling = doclingNode("doclingN");
        NodeDto agent = aiAgentNode("agentN");
        NodeDto end = duckbotEnd("endN");

        EdgeDto e1 = edge("startN", "doclingN", "OUTPUT-output", "INPUT-docling_input", List.of(
                row("startN", "s-out", "files.kind", "doclingN", "d-in", "files.kind", "string"),
                row("startN", "s-out", "files.mime_type", "doclingN", "d-in", "files.mime_type", "string"),
                row("startN", "s-out", "files.source", "doclingN", "d-in", "files.source", "string"),
                row("startN", "s-out", "files.data", "doclingN", "d-in", "files.data", "string"),
                row("startN", "s-out", "files.name", "doclingN", "d-in", "files.name", "string"),
                row("startN", "s-out", "files", "doclingN", "d-in", "files", "file"),
                row("startN", "s-out", "voices", "doclingN", "d-in", "files", "file")));
        EdgeDto e2 = edge("startN", "agentN", "OUTPUT-output", "INPUT-main_input", List.of(
                row("startN", "s-out", "msg", "agentN", "a-in", "prompt", "string"),
                row("startN", "s-out", "files", "agentN", "a-in", "files", "file")));
        EdgeDto e3 = edge("doclingN", "agentN", "OUTPUT-docling_output", "INPUT-main_input", List.of(
                row("doclingN", "d-out", "texts.data", "agentN", "a-in", "prompt", "string")));
        EdgeDto e4 = edge("agentN", "endN", "OUTPUT-main_output", "INPUT-input", List.of(
                row("agentN", "a-out", "final_answer", "endN", "e-in", "msg", "string")));

        List<NodeDto> nodes = List.of(start, docling, agent, end);
        List<EdgeDto> edges = List.of(e1, e2, e3, e4);
        WorkflowGraph graph = new WorkflowGraph("parDuck-" + UUID.randomUUID(), "Par Duck", "1", nodes, edges);

        ExecutionContext seed = new ExecutionContext();
        seed.setWorkflowExecutionId(businessKey);
        seed.setNodes(nodes);
        seed.setEdges(edges);
        AgenticInfo ai = new AgenticInfo("conv-" + UUID.randomUUID(), "agent", "summarize this pdf", true);
        ai.setIncludeFullHistory(includeFullHistory);
        if (withFile) {
            ConversationFileRefDto fref = new ConversationFileRefDto();
            fref.setFileId(fileId);
            fref.setName("doc.pdf");
            fref.setMimeType("application/pdf");
            ai.setAttachments(new ArrayList<>(List.of(fref)));
        }
        seed.setAgenticInfo(ai);
        ProcessContextRef ref = contextStore.snapshot(seed, null);

        ProcessInstance pi = deploymentService.deployAndStart(graph, null, businessKey,
                Map.of(EngineVariableNames.STUDIOQUACK_REF, ref), true);

        long deadline = System.currentTimeMillis() + 10_000L;
        while (sqsEngine.isProcessInstanceActive(pi.getId()) && System.currentTimeMillis() < deadline) {
            Thread.sleep(50L);
        }
        assertFalse(sqsEngine.isProcessInstanceActive(pi.getId()), label + " process must complete");
        assertEquals(1, captured.size(), label + " expected 1 agent job");
        @SuppressWarnings("unchecked")
        Map<String, Object> cur = (Map<String, Object>) captured.get(0).executionContext().get("currentNode");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> inputList = (List<Map<String, Object>>) cur.get("inputList");
        System.out.println("=== CASE " + label + " ===");
        System.out.println("ALL_OUTPUTS=" + contextStore.collectOutputsByNode(businessKey));
        System.out.println("AGENT_INPUT_LIST=" + inputList);
        System.out.println("AGENT_INPUT_VARS=" + captured.get(0).inputVariables());
        assertEquals(2, inputList.size(), label + " expected 2 rows in inputList");
        assertTrue(inputList.stream().anyMatch(m -> "startN".equals(m.get("nodeId"))
                && String.valueOf(((Map<?, ?>) m.get("value")).get("prompt")).contains("summarize this pdf")),
                label + " startN prompt missing/empty: " + inputList);
        if (withFile) {
            assertTrue(inputList.stream().anyMatch(m -> "doclingN".equals(m.get("nodeId"))
                    && "# PDF Body".equals(((Map<?, ?>) m.get("value")).get("prompt"))),
                    label + " doclingN converted text missing: " + inputList);
            Map<String, List<com.studioquack.common.dto.flow.InOutValueDto>> byNode =
                    contextStore.collectOutputsByNode(businessKey);
            Map<?, ?> toDocling = (Map<?, ?>) byNode.get("startN").stream()
                    .filter(o -> "doclingN".equals(o.getTargetNodeId()))
                    .findFirst().orElseThrow().getValue();
            assertFalse(toDocling.containsKey("files.kind"),
                    label + " dotted files.kind must not leak onto start payload: " + toDocling.keySet());
        } else {
            @SuppressWarnings("unchecked")
            Map<String, Object> mainInputVar = (Map<String, Object>) captured.get(0).inputVariables().get("main_input");
            assertTrue(String.valueOf(mainInputVar.get("prompt")).contains("summarize this pdf"),
                    label + " inputVariables.main_input overwritten by empty docling branch: " + mainInputVar);
        }
    }

    @Test
    void supportAssistantExactEdges_withAndWithoutFile_historyAndCompletion() throws Exception {
        runCase("history+file", true, true);
        runCase("history+nofile", true, false);
        runCase("completion+file", false, true);
        runCase("completion+nofile", false, false);
    }

    private static NodeDto duckbotStart(String id) {
        TemplateDto t = new TemplateDto();
        t.setCategory("conversion"); t.setNodeType("start");
        PortDto p = new PortDto(); p.setId("s-out"); p.setName("output"); p.setValue("output"); p.setType(PortType.OUTPUT);
        t.setPorts(new ArrayList<>(List.of(p)));
        NodeDto n = new NodeDto(); n.setId(id); n.setData(t); return n;
    }

    private static NodeDto duckbotEnd(String id) {
        TemplateDto t = new TemplateDto();
        t.setCategory("conversion"); t.setNodeType("end");
        PortDto p = new PortDto(); p.setId("e-in"); p.setName("input"); p.setValue("input"); p.setType(PortType.INPUT);
        t.setPorts(new ArrayList<>(List.of(p)));
        NodeDto n = new NodeDto(); n.setId(id); n.setData(t); return n;
    }

    private static NodeDto doclingNode(String id) {
        TemplateDto t = new TemplateDto();
        t.setJobType("docling-converter"); t.setBpmnType("custom.sandbox");
        PortDto in = new PortDto(); in.setId("d-in"); in.setName("docling_input"); in.setValue("docling_input"); in.setType(PortType.INPUT);
        PortDto out = new PortDto(); out.setId("d-out"); out.setName("docling_output"); out.setValue("docling_output"); out.setType(PortType.OUTPUT);
        t.setPorts(new ArrayList<>(List.of(in, out)));
        NodeDto n = new NodeDto(); n.setId(id); n.setData(t); return n;
    }

    private static NodeDto aiAgentNode(String id) {
        TemplateDto t = new TemplateDto();
        t.setBpmnType("custom.sandbox"); t.setNodeType("custom-script-executor");
        TemplateScriptDto script = new TemplateScriptDto(); script.setLanguage("python"); script.setScript("print('ok')");
        t.setTemplateScript(script);
        PortDto in = new PortDto(); in.setId("a-in"); in.setName("main_input"); in.setValue("main_input"); in.setType(PortType.INPUT);
        SchemaDto prompt = new SchemaDto(); prompt.setShortCode("prompt"); prompt.setType("string");
        SchemaDto files = new SchemaDto(); files.setShortCode("files"); files.setType("file");
        in.setSchema(List.of(prompt, files));
        PortDto out = new PortDto(); out.setId("a-out"); out.setName("main_output"); out.setValue("main_output"); out.setType(PortType.OUTPUT);
        t.setPorts(new ArrayList<>(List.of(in, out)));
        NodeDto n = new NodeDto(); n.setId(id); n.setData(t); return n;
    }

    private static EdgeTransformDto row(String sn, String sp, String spath, String tn, String tp, String tpath, String ttype) {
        EdgeTransformDto r = new EdgeTransformDto();
        r.setSourceNodeId(sn); r.setSourcePortId(sp); r.setSourcePath(spath);
        r.setTargetNodeId(tn); r.setTargetPortId(tp); r.setTargetPath(tpath);
        r.setTargetDataType(ttype);
        return r;
    }

    private static EdgeDto edge(String s, String t, String sh, String th, List<EdgeTransformDto> rows) {
        EdgeDto e = new EdgeDto();
        e.setSource(s); e.setTarget(t); e.setSourceHandle(sh); e.setTargetHandle(th);
        EdgeDataDto d = new EdgeDataDto(); d.setEdgeTransforms(new ArrayList<>(rows)); e.setData(d);
        return e;
    }
}
