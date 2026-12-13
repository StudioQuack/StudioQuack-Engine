package com.studioquack.sqs.command;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.channel.command.DaemonCommand;
import com.studioquack.sqs.channel.command.DaemonCommandHandler;
import com.studioquack.sqs.channel.command.DaemonCommandOutcome;
import com.studioquack.sqs.channel.config.SqsChannelProperties;
import com.studioquack.sqs.sandbox.oci.HardeningArgs;
import com.studioquack.sqs.sandbox.stateful.StatefulCaps;
import com.studioquack.sqs.sandbox.stateful.StatefulUserCaps;
import com.studioquack.sqs.sandbox.stateful.StatefulInstanceManager;
import com.studioquack.sqs.sandbox.stateful.StatefulInstanceManager.StartResult;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Handles the BE-pushed {@code start-stateful-instance} command: bring up the env's single stateful instance
 * for an image ref (named container + named persistent volume, NOT {@code --rm}) and report its
 * identity so the BE records {@code instanceId}/{@code containerId}. Wire contract (matches the BE
 * {@code StatefulInstanceServiceImpl} payload builder): payload: {envId, imageRef, stateful} result:
 * {instanceId, containerId, status, health} status RUNNING on success. A newly created instance takes
 * host-sized caps. An instance that already exists keeps its current limits. A {@code caps}
 * object in the payload is ignored.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class StartStatefulInstanceCommandHandler implements DaemonCommandHandler {

    /**
     * BE wire command type (matches the control plane).
     */
    public static final String TYPE = "start-stateful-instance";

    private final ObjectMapper objectMapper;
    private final StatefulInstanceManager manager;

    private SqsChannelProperties channel;

    private StatefulUserCaps userCaps = new StatefulUserCaps(0, 0, 0, 0);

    @Autowired(required = false)
    public void setChannelProperties(SqsChannelProperties channel) {
        this.channel = channel;
    }

    @Autowired(required = false)
    public void setUserCaps(StatefulUserCaps userCaps) {
        if (userCaps != null) {
            this.userCaps = userCaps;
        }
    }

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public DaemonCommandOutcome handle(DaemonCommand command) {
        JsonNode payload;
        try {
            payload = objectMapper.readTree(command.payload() == null ? "{}" : command.payload());
        } catch (Exception parse) {
            return DaemonCommandOutcome.failed("start-stateful-instance: malformed payload: " + message(parse));
        }
        final String envId;
        try {
            envId = CommandEnvGuard.resolveAndVerifyEnvId(
                    text(payload, "envId"), channel == null ? null : channel.getEnvId());
        } catch (IllegalArgumentException mismatch) {
            return DaemonCommandOutcome.failed("start-stateful-instance: " + mismatch.getMessage());
        }
        String imageRef = text(payload, "imageRef");
        if (imageRef == null || imageRef.isBlank()) {
            return DaemonCommandOutcome.failed("start-stateful-instance: payload missing 'imageRef'");
        }
        final String safeImageRef;
        try {
            safeImageRef = HardeningArgs.requireSafeImageRef(imageRef);
        } catch (IllegalArgumentException badRef) {
            return DaemonCommandOutcome.failed("start-stateful-instance: " + badRef.getMessage());
        }
        boolean stateful = payload.path("stateful").asBoolean(true);
        StatefulCaps recorded = manager.recordedCaps(envId, safeImageRef).orElse(null);
        StatefulCaps caps = recorded != null ? recorded : userCaps.forNewInstance();
        if (recorded != null && caps.cpu() <= 0 && caps.ramMb() <= 0) {
            log.warn("start-stateful-instance env={} ref={} keeps its current limits with no memory "
                    + "or cpu cap until they are changed", envId, safeImageRef);
        }
        try {
            // One live instance per (env, imageRef). The manager enforces it by


            // Live container is never bounced out from under in-flight work.
            StartResult result = manager.start(envId, safeImageRef, stateful, caps);
            return DaemonCommandOutcome.ok(objectMapper.writeValueAsString(result));
        } catch (Exception ex) {
            log.warn("start-stateful-instance.failed env={} imageRef={}: {}", envId, safeImageRef, ex.toString());
            return DaemonCommandOutcome.failed("start-stateful-instance failed: " + message(ex));
        }
    }

    private static String text(JsonNode node, String field) {
        JsonNode v = node == null ? null : node.get(field);
        return (v == null || v.isNull()) ? null : v.asText();
    }

    private static String message(Throwable t) {
        return t.getMessage() == null ? t.toString() : t.getMessage();
    }
}
