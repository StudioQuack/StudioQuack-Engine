package com.studioquack.sqs.execution.transform;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.common.dto.flow.ConnectionDetailDto;
import com.studioquack.common.dto.flow.ConnectionDto;
import com.studioquack.common.dto.flow.EdgeDto;
import com.studioquack.common.dto.flow.NodeDto;
import com.studioquack.common.dto.flow.PortDto;
import com.studioquack.common.dto.flow.TemplateDto;
import com.studioquack.common.enums.flow.PortType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class ConnectionBuilderPortValueTest {

    @Test
    void displayNamePortStillFansOutThroughAGatewayByItsValue() {
        NodeDto approval = node("approve", "duckbot.approval", "task",
                port("Task Output", "task_output", PortType.OUTPUT));
        NodeDto gateway = node("gw", "exclusive.gateway", "gateway",
                port("In", "in", PortType.INPUT),
                port("Out", "out", PortType.OUTPUT));
        NodeDto approved = node("approved", "message.end.event", "end",
                port("input", "input", PortType.INPUT));
        NodeDto rejected = node("rejected", "message.end.event", "end",
                port("input", "input", PortType.INPUT));

        new ConnectionBuilder(new JoltTransformService(new ObjectMapper())).buildConnections(
                approval,
                List.of(approval, gateway, approved, rejected),
                List.of(
                        edge("approve", "OUTPUT-task_output", "gw", "INPUT-in"),
                        edge("gw", "OUTPUT-out", "approved", "INPUT-input"),
                        edge("gw", "OUTPUT-out", "rejected", "INPUT-input")));

        List<ConnectionDto> wires = approval.findConnectionListByPortValue("task_output");
        assertNotNull(wires);
        assertEquals(1, wires.size());
        Set<String> targets = wires.get(0).getConnectionDetailList().stream()
                .map(ConnectionDetailDto::getNodeId)
                .collect(Collectors.toSet());
        assertEquals(Set.of("approved", "rejected"), targets);
    }

    @Test
    void gatewayWithHandlelessOutgoingEdgesKeepsGatewayStubForOutputs() {
        NodeDto approval = node("approve", "duckbot.approval", "task",
                port("Task Output", "task_output", PortType.OUTPUT));
        NodeDto gateway = node("gw", "exclusive.gateway", null,
                port("In", "in", PortType.INPUT));
        NodeDto approved = node("approved", "end.event", "end");

        EdgeDto gwToEnd = new EdgeDto();
        gwToEnd.setSource("gw");
        gwToEnd.setTarget("approved");

        new ConnectionBuilder(new JoltTransformService(new ObjectMapper())).buildConnections(
                approval,
                List.of(approval, gateway, approved),
                List.of(edge("approve", "OUTPUT-task_output", "gw", "INPUT-in"), gwToEnd));

        List<ConnectionDto> wires = approval.findConnectionListByPortValue("task_output");
        assertNotNull(wires);
        assertEquals(1, wires.size());
        Set<String> targets = wires.get(0).getConnectionDetailList().stream()
                .map(ConnectionDetailDto::getNodeId)
                .collect(Collectors.toSet());
        assertEquals(Set.of("gw"), targets);
    }

    private static NodeDto node(String id, String bpmnType, String nodeType, PortDto... ports) {
        TemplateDto template = new TemplateDto();
        template.setBpmnType(bpmnType);
        template.setNodeType(nodeType);
        template.setPorts(List.of(ports));
        NodeDto node = new NodeDto();
        node.setId(id);
        node.setData(template);
        return node;
    }

    private static PortDto port(String name, String value, PortType type) {
        PortDto port = new PortDto();
        port.setName(name);
        port.setValue(value);
        port.setType(type);
        return port;
    }

    private static EdgeDto edge(String source, String sourceHandle, String target, String targetHandle) {
        EdgeDto edge = new EdgeDto();
        edge.setSource(source);
        edge.setSourceHandle(sourceHandle);
        edge.setTarget(target);
        edge.setTargetHandle(targetHandle);
        return edge;
    }
}
