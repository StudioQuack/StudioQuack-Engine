package com.studioquack.sqs.engine.strategy.impl;

import com.studioquack.common.dto.flow.NodeDto;
import com.studioquack.sqs.engine.strategy.ActivitiFlowNodeStrategy;
import org.activiti.bpmn.model.BpmnModel;
import org.activiti.bpmn.model.EndEvent;
import org.activiti.bpmn.model.ErrorEventDefinition;
import org.activiti.bpmn.model.Process;
import org.apache.commons.lang3.StringUtils;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;

/**
 * {@code error.end.event} → Activiti {@link EndEvent} + {@link ErrorEventDefinition} (as-is).
 * Params {@code name}, {@code code}. The error is registered on the {@link BpmnModel} so a
 * matching error boundary can catch it by code.
 */
@Order(1)
@Component("activitiErrorEndStrategy")
public class ActivitiErrorEndStrategy implements ActivitiFlowNodeStrategy {

    @Override
    public boolean supports(String bpmnType) {
        return "error.end.event".equalsIgnoreCase(bpmnType);
    }

    @Override
    public GeneratedNode create(BpmnModel model, Process process, NodeDto node, String nodeLabel) {
        String code = node.getData().findParameterValueByShortCode("code");
        String name = node.getData().findParameterValueByShortCode("name");
        String errorCode = StringUtils.defaultIfBlank(code, StringUtils.defaultIfBlank(name, "ERROR"));
        String errorRef = resolveErrorRef(model, errorCode);
        // addError(errorRef, errorName, errorCode) — errorRef is what the definition points at.
        model.addError(errorRef, StringUtils.defaultIfBlank(name, errorCode), errorCode);

        EndEvent endEvent = new EndEvent();
        endEvent.setId("node_" + node.getId());
        endEvent.setName(nodeLabel);
        ErrorEventDefinition def = new ErrorEventDefinition();
        def.setErrorRef(errorRef);
        endEvent.addEventDefinition(def);
        process.addFlowElement(endEvent);
        return GeneratedNode.single(endEvent.getId());
    }

    /**
     * Returns {@code Error_<sanitized>} when unused or already bound to {@code errorCode}; appends
     * a short deterministic SHA-256 suffix when another distinct {@code errorCode} sanitized to the
     * same XML ID so neither overwrites the other's runtime {@code errorCode}.
     */
    static String resolveErrorRef(BpmnModel model, String errorCode) {
        String baseRef = "Error_" + errorCode.replaceAll("[^A-Za-z0-9_]", "_");
        Map<String, org.activiti.bpmn.model.Error> existing = model == null ? null : model.getErrors();
        if (existing == null || !existing.containsKey(baseRef)
                || errorCodeMatches(existing.get(baseRef), errorCode)) {
            return baseRef;
        }
        String hashed = baseRef + "_" + shortHashHex(errorCode);
        if (!existing.containsKey(hashed) || errorCodeMatches(existing.get(hashed), errorCode)) {
            return hashed;
        }
        for (int suffix = 2; ; suffix++) {
            String candidate = hashed + "_" + suffix;
            if (!existing.containsKey(candidate) || errorCodeMatches(existing.get(candidate), errorCode)) {
                return candidate;
            }
        }
    }

    private static boolean errorCodeMatches(org.activiti.bpmn.model.Error err, String errorCode) {
        return err != null && Objects.equals(err.getErrorCode(), errorCode);
    }

    private static String shortHashHex(String input) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest, 0, 4);
        } catch (NoSuchAlgorithmException e) {
            return Integer.toHexString(input.hashCode());
        }
    }
}
