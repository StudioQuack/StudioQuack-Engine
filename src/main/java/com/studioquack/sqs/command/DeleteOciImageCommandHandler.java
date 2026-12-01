package com.studioquack.sqs.command;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.channel.command.DaemonCommand;
import com.studioquack.sqs.channel.command.DaemonCommandHandler;
import com.studioquack.sqs.channel.command.DaemonCommandOutcome;
import com.studioquack.sqs.channel.config.SqsChannelProperties;
import com.studioquack.sqs.sandbox.oci.HardeningArgs;
import com.studioquack.sqs.sandbox.stateful.StatefulInstance;
import com.studioquack.sqs.sandbox.stateful.StatefulInstanceManager;
import com.studioquack.sqs.sandbox.stateful.StatefulInstanceManager.DeleteResult;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * ITEM 5 — handles the BE-pushed {@code delete-oci-image} command: {@code podman rmi} the given ref and purge
 * any legacy uploaded blob for it. The BE removes its own canonical registry row separately, so this is a
 * best-effort daemon-store cleanup.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DeleteOciImageCommandHandler implements DaemonCommandHandler {

    /**
     * BE wire command type (matches the control plane).
     */
    public static final String TYPE = "delete-oci-image";

    private final ObjectMapper objectMapper;
    private final StatefulInstanceManager manager;

    private SqsChannelProperties channel;

    @Autowired(required = false)
    public void setChannelProperties(SqsChannelProperties channel) {
        this.channel = channel;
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
            return DaemonCommandOutcome.failed("delete-oci-image: malformed payload: " + message(parse));
        }
        final String envId;
        try {
            envId = CommandEnvGuard.resolveAndVerifyEnvId(
                    text(payload, "envId"), channel == null ? null : channel.getEnvId());
        } catch (IllegalArgumentException mismatch) {
            return DaemonCommandOutcome.failed("delete-oci-image: " + mismatch.getMessage());
        }
        String refRaw = text(payload, "ref");
        if (refRaw == null || refRaw.isBlank()) {
            return DaemonCommandOutcome.failed("delete-oci-image: payload missing 'ref'");
        }
        final String ref;
        try {
            ref = HardeningArgs.requireSafeImageRef(refRaw);
        } catch (IllegalArgumentException badRef) {
            return DaemonCommandOutcome.failed("delete-oci-image: " + badRef.getMessage());
        }
        if (StatefulInstance.isPlatformManagedImageRef(ref)) {
            return DaemonCommandOutcome.failed("delete-oci-image: platform-managed image ref refused");
        }
        try {
            DeleteResult result = manager.deleteImage(envId, ref);
            return DaemonCommandOutcome.ok(objectMapper.writeValueAsString(result));
        } catch (Exception ex) {
            log.warn("delete-oci-image.failed ref={}: {}", ref, ex.toString());
            return DaemonCommandOutcome.failed("delete-oci-image failed: " + message(ex));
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
