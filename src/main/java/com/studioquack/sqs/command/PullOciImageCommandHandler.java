package com.studioquack.sqs.command;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.channel.command.DaemonCommand;
import com.studioquack.sqs.channel.command.DaemonCommandHandler;
import com.studioquack.sqs.channel.command.DaemonCommandOutcome;
import com.studioquack.sqs.channel.config.SqsChannelProperties;
import com.studioquack.sqs.sandbox.oci.HardeningArgs;
import com.studioquack.sqs.sandbox.stateful.OciImageDigestReporter;
import com.studioquack.sqs.sandbox.stateful.StatefulInstance;
import com.studioquack.sqs.sandbox.stateful.StatefulInstanceManager;
import com.studioquack.sqs.sandbox.stateful.StatefulInstanceManager.LoadResult;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Handles the control plane {@code pull-oci-image} command: {@code podman pull} the given public
 * registry ref anonymously, resolve its content digest, and report it back so the control plane
 * flips its custom-image record from DOWNLOADING to ACTIVE (or FAILED). Supersedes the tarball
 * {@code load-oci-image} upload flow for public registry images.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class PullOciImageCommandHandler implements DaemonCommandHandler {

    /**
     * BE wire command type (matches the control plane).
     */
    public static final String TYPE = "pull-oci-image";

    private final ObjectMapper objectMapper;
    private final StatefulInstanceManager manager;
    private final OciImageDigestReporter digestReporter;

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
            return DaemonCommandOutcome.failed("pull-oci-image: malformed payload: " + message(parse));
        }
        final String envId;
        try {
            envId = CommandEnvGuard.resolveAndVerifyEnvId(
                    text(payload, "envId"), channel == null ? null : channel.getEnvId());
        } catch (IllegalArgumentException mismatch) {
            return DaemonCommandOutcome.failed("pull-oci-image: " + mismatch.getMessage());
        }
        String refRaw = text(payload, "ref");
        String displayName = text(payload, "displayName");
        if (refRaw == null || refRaw.isBlank()) {
            return DaemonCommandOutcome.failed("pull-oci-image: payload missing 'ref'");
        }
        final String ref;
        try {
            ref = HardeningArgs.requireSafeImageRef(refRaw);
        } catch (IllegalArgumentException badRef) {
            return DaemonCommandOutcome.failed("pull-oci-image: " + badRef.getMessage());
        }
        if (StatefulInstance.isPlatformManagedImageRef(ref)) {
            return DaemonCommandOutcome.failed("pull-oci-image: platform-managed image ref refused");
        }
        try {
            LoadResult result = manager.pullImage(envId, ref, displayName);
            // Report ACTIVE/FAILED (+ digest) so the control plane registry flips.
            // The command result below is the canonical fallback when the channel is off.
            digestReporter.report(envId, ref, result.digest(), result.status());
            return DaemonCommandOutcome.ok(objectMapper.writeValueAsString(result));
        } catch (Exception ex) {
            log.warn("pull-oci-image.failed ref={}: {}", ref, ex.toString());
            return DaemonCommandOutcome.failed("pull-oci-image failed: " + message(ex));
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
