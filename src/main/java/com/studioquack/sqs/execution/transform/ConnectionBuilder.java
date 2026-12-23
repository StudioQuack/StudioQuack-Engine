package com.studioquack.sqs.execution.transform;

import com.studioquack.common.dto.flow.ConnectionDetailDto;
import com.studioquack.common.dto.flow.ConnectionDto;
import com.studioquack.common.dto.flow.EdgeDataDto;
import com.studioquack.common.dto.flow.EdgeDto;
import com.studioquack.common.dto.flow.EdgeTransformDto;
import com.studioquack.common.dto.flow.NodeDto;
import com.studioquack.common.dto.flow.ParameterDto;
import com.studioquack.common.dto.flow.PortDto;
import com.studioquack.common.dto.flow.SchemaItemDto;
import com.studioquack.common.dto.flow.SpecListForNodeOutputDto;
import com.studioquack.common.dto.flow.TemplateDto;
import com.studioquack.common.enums.flow.PortType;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Builds the current node's {@code connectionList} (the wiring the helper channel walks to
 * resolve {@code studioquack.execute(port)}) and collects each edge's transforms. Ported
 * from the control plane {@code ConnectionBuilder} with the {@code commons-collections3 MapUtils}
 * / {@code Strings.CI/CS} calls swapped for {@code commons-lang3} + JDK equivalents to keep
 * the daemon dependency surface lean.
 *
 * <p><b>No in-process JOLT here (Mapping Invariant 14).</b> Like the control plane, this builder
 * only <em>collects</em> the per-output JOLT spec list onto {@code specListForNodeOutput};
 * it never applies JOLT to values. Inter-node JOLT is the downstream node's inbound leg.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ConnectionBuilder {

    private final JoltTransformService joltTransformService;

    public void buildConnections(NodeDto currentNode, List<NodeDto> nodes, List<EdgeDto> edges) {
        Set<String> visitingGateways = new HashSet<>();
        if (currentNode != null && currentNode.getData() != null
                && "gateway".equals(currentNode.getData().getNodeType())
                && currentNode.getId() != null) {
            visitingGateways.add(currentNode.getId());
        }
        buildConnections(currentNode, nodes, edges, visitingGateways);
    }

    private void buildConnections(NodeDto currentNode, List<NodeDto> nodes, List<EdgeDto> edges,
                                  Set<String> visitingGateways) {
        if (Objects.isNull(currentNode) || edges == null) {
            return;
        }
        List<ConnectionDto> connectionList = new ArrayList<>();
        for (EdgeDto edge : edges) {
            if (Objects.nonNull(edge.getData())) {
                if (currentNode.getId().equals(edge.getTarget())) {
                    addEdgeTransformListForCurrentNode(currentNode, edge);
                } else if (currentNode.getId().equals(edge.getSource())) {
                    addEdgeTransformListForCurrentNode(currentNode, edge);
                    transformedOutputValue(currentNode, edge);
                }
            }

            if (!currentNode.getId().equals(edge.getSource())) {
                continue;
            }

            String sourceHandle = edge.getSourceHandle();
            String targetHandle = edge.getTargetHandle();
            if (StringUtils.isEmpty(sourceHandle) || StringUtils.isEmpty(targetHandle)) {
                continue;
            }

            String sourcePortName = getPortNameFromHandle(sourceHandle);
            PortType sourcePortType = getPortTypeFromHandle(sourceHandle);
            String targetPortName = getPortNameFromHandle(targetHandle);
            if (StringUtils.isEmpty(sourcePortName) || Objects.isNull(sourcePortType)
                    || StringUtils.isEmpty(targetPortName)) {
                continue;
            }

            String finalSourcePortName = sourcePortName;
            ConnectionDto connection = connectionList.stream()
                    .filter(conn -> StringUtils.equalsIgnoreCase(conn.getPortName(), finalSourcePortName))
                    .findFirst()
                    .orElse(new ConnectionDto());

            NodeDto targetNode = nodes == null ? null : nodes.stream()
                    .filter(item -> edge.getTarget().equals(item.getId()))
                    .findFirst()
                    .orElse(null);
            if (Objects.isNull(targetNode) || Objects.isNull(targetNode.getData())) {
                continue;
            }

            ConnectionDetailDto connectionDetail = new ConnectionDetailDto();
            TemplateDto targetTemplate = targetNode.getData();
            connectionDetail.setNodeId(targetNode.getId());
            List<ParameterDto> configurationParameters = targetTemplate.getConfigurationParameters();
            List<ParameterDto> publicParameters = new ArrayList<>();
            if (configurationParameters != null) {
                for (ParameterDto configurationParameter : configurationParameters) {
                    if (configurationParameter.isPublic()) {
                        publicParameters.add(configurationParameter);
                    }
                }
            }

            connectionDetail.setConfigurationParameters(publicParameters);
            // Handles carry the port value (task_output), not the display name (Task Output).
            connectionDetail.setPortDto(findPort(targetTemplate, targetPortName));
            connectionDetail.setBpmnType(targetTemplate.getBpmnType());
            connection.setNodeId(targetNode.getId());
            connection.setNodeType(targetTemplate.getNodeType());
            connection.setBpmnType(targetTemplate.getBpmnType());
            connection.setJobType(targetTemplate.getJobType());
            connection.setPortName(sourcePortName);

            connection.setPortValue(sourcePortValue(currentNode, sourcePortName));
            connection.setPortType(sourcePortType);
            connection.getConnectionDetailList().add(connectionDetail);

            boolean isGatewayForTargetNode = isGateway(targetNode);
            if (isGatewayForTargetNode) {
                String gatewayId = targetNode.getId();
                // Per-path visiting set breaks gateway cycles while still allowing diamond joins.
                if (gatewayId != null && visitingGateways.add(gatewayId)) {
                    try {
                        buildConnections(targetNode, nodes, edges, visitingGateways);
                    } finally {
                        visitingGateways.remove(gatewayId);
                    }
                    List<ConnectionDetailDto> expanded = new ArrayList<>();
                    List<ConnectionDto> gatewayConnections = targetNode.getConnectionList();
                    if (gatewayConnections != null) {
                        for (ConnectionDto gatewayConnection : gatewayConnections) {
                            if (gatewayConnection.getConnectionDetailList() != null) {
                                expanded.addAll(gatewayConnection.getConnectionDetailList());
                            }
                        }
                    }
                    if (!expanded.isEmpty()) {
                        // Replace only the gateway stub so sibling fan-out targets on the same port stay intact.
                        connection.getConnectionDetailList().remove(connectionDetail);
                        connection.getConnectionDetailList().addAll(expanded);
                    }
                } else {
                    connection.getConnectionDetailList().remove(connectionDetail);
                    log.warn("ConnectionBuilder: cycle detected at gateway {} from node {} — breaking cycle",
                            gatewayId, currentNode.getId());
                }
            }

            boolean hasNotPortType = connectionList.stream()
                    .noneMatch(conn -> StringUtils.equalsIgnoreCase(conn.getPortName(), finalSourcePortName));
            if (hasNotPortType) {
                connectionList.add(connection);
            }
        }

        currentNode.setConnectionList(connectionList);
    }

    private void addEdgeTransformListForCurrentNode(NodeDto currentNode, EdgeDto edge) {
        if (Objects.isNull(currentNode.getEdgeTransformListForCurrentNode())) {
            currentNode.setEdgeTransformListForCurrentNode(new ArrayList<>());
        }

        List<EdgeTransformDto> edgeTransformDtoList = edge.getData().getEdgeTransforms();
        if (CollectionUtils.isNotEmpty(edgeTransformDtoList)) {
            edgeTransformDtoList.forEach(edgeTransformDto -> {
                edgeTransformDto.setSourcePortShortCode(extractShortCode(edge.getSourceHandle()));
                edgeTransformDto.setTargetPortShortCode(extractShortCode(edge.getTargetHandle()));
            });
            currentNode.getEdgeTransformListForCurrentNode().addAll(edgeTransformDtoList);
        }

        List<SchemaItemDto> schemaItemDtoList = edge.getData().getSchemaItems();
        if (CollectionUtils.isNotEmpty(schemaItemDtoList)) {
            List<EdgeTransformDto> finalList = CollectionUtils.isEmpty(edgeTransformDtoList)
                    ? new ArrayList<>() : edgeTransformDtoList;
            schemaItemDtoList.forEach(schemaItemDto ->
                    processSchemaItem(currentNode, edge, finalList, schemaItemDto));
        }
    }

    private void processSchemaItem(NodeDto currentNode, EdgeDto edge,
                                   List<EdgeTransformDto> edgeTransformDtoList, SchemaItemDto schemaItemDto) {
        if ("source".equals(schemaItemDto.getType())) {
            handleSchemaItem(currentNode, edge, edgeTransformDtoList, schemaItemDto, true);
        } else if ("target".equals(schemaItemDto.getType())) {
            handleSchemaItem(currentNode, edge, edgeTransformDtoList, schemaItemDto, false);
        }
    }

    private void handleSchemaItem(NodeDto currentNode, EdgeDto edge,
                                  List<EdgeTransformDto> edgeTransformDtoList,
                                  SchemaItemDto schemaItemDto, boolean isSource) {
        EdgeTransformDto existingTransform = edgeTransformDtoList.stream()
                .filter(et -> isSource
                        ? Objects.equals(et.getSourceNodeId(), schemaItemDto.getNodeId())
                                && Objects.equals(et.getSourcePath(), schemaItemDto.getShortCode())
                        : Objects.equals(et.getTargetNodeId(), schemaItemDto.getNodeId())
                                && Objects.equals(et.getTargetPath(), schemaItemDto.getShortCode()))
                .findFirst()
                .orElse(null);

        if (Objects.nonNull(existingTransform)) {
            if (isSource) {
                existingTransform.setSourcePathValue(
                        Objects.nonNull(schemaItemDto.getValue()) ? schemaItemDto.getValue().toString() : null);
                existingTransform.setSourceDescription(schemaItemDto.getDescription());
            } else {
                existingTransform.setTargetPathValue(
                        Objects.nonNull(schemaItemDto.getValue()) ? schemaItemDto.getValue().toString() : null);
                existingTransform.setTargetDescription(schemaItemDto.getDescription());
            }
        } else {
            EdgeTransformDto newEdgeTransformDto = new EdgeTransformDto();
            if (isSource) {
                newEdgeTransformDto.setSourceNodeId(schemaItemDto.getNodeId());
                newEdgeTransformDto.setSourcePath(schemaItemDto.getShortCode());
                newEdgeTransformDto.setSourcePathValue(
                        Objects.nonNull(schemaItemDto.getValue()) ? schemaItemDto.getValue().toString() : null);
                newEdgeTransformDto.setSourceDescription(schemaItemDto.getDescription());
                newEdgeTransformDto.setSourcePortShortCode(extractShortCode(edge.getSourceHandle()));
                newEdgeTransformDto.setTargetPortShortCode(extractShortCode(edge.getTargetHandle()));
                newEdgeTransformDto.setTargetNodeId(edge.getTarget());
            } else {
                newEdgeTransformDto.setTargetNodeId(schemaItemDto.getNodeId());
                newEdgeTransformDto.setTargetPath(schemaItemDto.getShortCode());
                newEdgeTransformDto.setTargetPathValue(
                        Objects.nonNull(schemaItemDto.getValue()) ? schemaItemDto.getValue().toString() : null);
                newEdgeTransformDto.setTargetDescription(schemaItemDto.getDescription());
                newEdgeTransformDto.setTargetPortShortCode(extractShortCode(edge.getTargetHandle()));
                newEdgeTransformDto.setSourcePortShortCode(extractShortCode(edge.getSourceHandle()));
                newEdgeTransformDto.setSourceNodeId(edge.getSource());
            }
            currentNode.getEdgeTransformListForCurrentNode().add(newEdgeTransformDto);
        }
    }

    private String extractShortCode(String handle) {
        return getPortNameFromHandle(handle);
    }

    /**
     * Collects the per-output JOLT spec list onto {@code currentNode.specListForNodeOutput}
     * WITHOUT applying it. The application (if any) is the downstream node's inbound leg —
     * this method exists only for the function sub-process aggregator's parity shape.
     */
    private void transformedOutputValue(NodeDto currentNode, EdgeDto edge) {
        EdgeDataDto edgeData = edge.getData();
        if (CollectionUtils.isEmpty(edgeData.getEdgeTransforms())) {
            return;
        }
        String currentNodeId = currentNode.getId();
        boolean isGateway = isGateway(currentNode);
        Map<String, List<EdgeTransformDto>> edgeTransformsForOutputMap = new HashMap<>();

        if (isGateway) {
            for (ConnectionDto connectionDto : currentNode.getConnectionList()) {
                for (ConnectionDetailDto connectionDetailDto : connectionDto.getConnectionDetailList()) {
                    Map<String, List<EdgeTransformDto>> outputSchema = edgeData.getEdgeTransforms().stream()
                            .filter(item -> "schema".equalsIgnoreCase(item.getTargetSchemaType()))
                            .filter(item -> Objects.equals(item.getTargetNodeId(), connectionDetailDto.getNodeId()))
                            .filter(item -> Objects.nonNull(item.getSourceNodeId()))
                            .collect(Collectors.groupingBy(EdgeTransformDto::getSourceNodeId));
                    edgeTransformsForOutputMap.putAll(outputSchema);
                }
            }
        } else {
            edgeTransformsForOutputMap = edgeData.getEdgeTransforms().stream()
                    .filter(item -> "outputSchema".equalsIgnoreCase(item.getTargetSchemaType()))
                    .filter(item -> Objects.equals(item.getTargetNodeId(), currentNodeId))
                    .filter(item -> Objects.nonNull(item.getSourceNodeId()))
                    .collect(Collectors.groupingBy(EdgeTransformDto::getSourceNodeId));
        }

        if (edgeTransformsForOutputMap.isEmpty()) {
            return;
        }

        List<SpecListForNodeOutputDto> specListForNodeOutput = new ArrayList<>();
        for (Map.Entry<String, List<EdgeTransformDto>> entry : edgeTransformsForOutputMap.entrySet()) {
            List<Object> joltSpecList = joltTransformService.convertJoltSpec(entry.getValue());
            if (CollectionUtils.isEmpty(joltSpecList)) {
                continue;
            }
            specListForNodeOutput.add(new SpecListForNodeOutputDto(entry.getKey(), joltSpecList));
        }

        if (CollectionUtils.isEmpty(specListForNodeOutput)) {
            return;
        }
        if (CollectionUtils.isEmpty(currentNode.getSpecListForNodeOutput())) {
            currentNode.setSpecListForNodeOutput(new ArrayList<>());
        }
        currentNode.getSpecListForNodeOutput().addAll(specListForNodeOutput);
    }

    private String getPortNameFromHandle(String handle) {
        if (handle == null) {
            return null;
        }
        int dash = handle.indexOf('-');
        if (dash <= 0 || dash >= handle.length() - 1) {
            return null;
        }
        return handle.substring(dash + 1);
    }

    private PortType getPortTypeFromHandle(String handle) {
        if (handle == null) {
            return null;
        }
        int dash = handle.indexOf('-');
        if (dash <= 0 || dash >= handle.length() - 1) {
            return null;
        }
        String prefix = handle.substring(0, dash).trim().toUpperCase(Locale.ROOT);
        try {
            return PortType.valueOf(prefix);
        } catch (IllegalArgumentException ex) {
            log.warn("ConnectionBuilder: unknown PortType '{}' in handle '{}'", prefix, handle);
            return null;
        }
    }

    /** Edge handles name the port value. Display names ("Task Output") are only a fallback. */
    private static PortDto findPort(TemplateDto template, String handleToken) {
        if (template == null || template.getPorts() == null || StringUtils.isEmpty(handleToken)) {
            return null;
        }
        PortDto byName = null;
        for (PortDto port : template.getPorts()) {
            if (port == null) {
                continue;
            }
            if (handleToken.equals(port.getValue())) {
                return port;
            }
            if (byName == null && handleToken.equals(port.getName())) {
                byName = port;
            }
        }
        return byName;
    }

    /** The value fan-out looks up. Never blank: an unresolved handle still keys the wire. */
    private static String sourcePortValue(NodeDto node, String handleToken) {
        PortDto port = node == null ? null : findPort(node.getData(), handleToken);
        if (port != null && StringUtils.isNotEmpty(port.getValue())) {
            return port.getValue();
        }
        return StringUtils.defaultString(handleToken);
    }

    private static boolean isGateway(NodeDto node) {
        if (node == null || node.getData() == null) {
            return false;
        }
        if ("gateway".equalsIgnoreCase(node.getData().getNodeType())) {
            return true;
        }
        String bpmnType = node.getData().getBpmnType();
        return bpmnType != null && bpmnType.toLowerCase(Locale.ROOT).contains("gateway");
    }
}
