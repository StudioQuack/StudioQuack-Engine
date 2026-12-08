package com.studioquack.sqs.command;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.studioquack.sqs.channel.command.DaemonCommand;
import com.studioquack.sqs.channel.command.DaemonCommandHandler;
import com.studioquack.sqs.channel.command.DaemonCommandOutcome;
import com.studioquack.sqs.channel.config.SqsChannelProperties;
import com.studioquack.sqs.sandbox.oci.HardeningArgs;
import com.studioquack.sqs.sandbox.oci.OciBuildContextStore;
import com.studioquack.sqs.sandbox.oci.OciBuildPathValidator;
import com.studioquack.sqs.sandbox.oci.OciImageBuildService;
import com.studioquack.sqs.sandbox.oci.OciImageBuildService.BuildRequest;
import com.studioquack.sqs.sandbox.stateful.StatefulInstance;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Handles BE-pushed {@code build-oci-image}: validate + accept immediately, then
 * {@link OciImageBuildService#submit} runs {@code podman build} asynchronously. Wire contract: payload:
 * {envId, buildId, ref, displayName?, wallClockSeconds?} result: {accepted:true, buildId, ref} — NEVER waits
 * for the build. Missing staged context fails the command outcome and reports terminal FAILED
 * without submitting (the command channel must not be held open for the build).
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class BuildOciImageCommandHandler implements DaemonCommandHandler {

    /**
     * BE wire command type (matches the control plane).
     */
    public static final String TYPE = "build-oci-image";

    /** Minimum wall-clock budget for user-submitted image builds (10 s). */
    public static final int MIN_WALL_CLOCK_SECONDS = 10;
    /** Maximum wall-clock budget for user-submitted image builds (30 min). */
    public static final int MAX_WALL_CLOCK_SECONDS = 1800;

    private final ObjectMapper objectMapper;
    private final OciBuildContextStore contextStore;
    private final OciImageBuildService buildService;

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
            return DaemonCommandOutcome.failed("build-oci-image: malformed payload: " + message(parse));
        }
        final String envId;
        try {
            envId = CommandEnvGuard.resolveAndVerifyEnvId(
                    text(payload, "envId"), channel == null ? null : channel.getEnvId());
        } catch (IllegalArgumentException mismatch) {
            return DaemonCommandOutcome.failed("build-oci-image: " + mismatch.getMessage());
        }
        String buildIdRaw = text(payload, "buildId");
        String refRaw = text(payload, "ref");
        String displayName = text(payload, "displayName");
        if (buildIdRaw == null || buildIdRaw.isBlank()) {
            return DaemonCommandOutcome.failed("build-oci-image: payload missing 'buildId'");
        }
        if (refRaw == null || refRaw.isBlank()) {
            return DaemonCommandOutcome.failed("build-oci-image: payload missing 'ref'");
        }
        final String buildId;
        final String ref;
        try {
            buildId = OciBuildPathValidator.requireBuildId(buildIdRaw);
            ref = HardeningArgs.requireSafeImageRef(refRaw);
        } catch (IllegalArgumentException bad) {
            return DaemonCommandOutcome.failed("build-oci-image: " + bad.getMessage());
        }
        if (StatefulInstance.isPlatformManagedImageRef(ref)) {
            return DaemonCommandOutcome.failed("build-oci-image: platform-managed image ref refused");
        }
        // Refuse before submit when the staged context is gone — do not queue a doomed build.
        if (!contextStore.contextExists(buildId)) {
            String error = "build-oci-image: build context missing for buildId=" + buildId;
            // A failed command outcome alone leaves the image row BUILDING.
            reportRejectedBuild(envId, buildId, ref, error);
            return DaemonCommandOutcome.failed(error);
        }
        int wall = payload.hasNonNull("wallClockSeconds")
                ? payload.get("wallClockSeconds").asInt(OciImageBuildService.DEFAULT_WALL_CLOCK_SECONDS)
                : OciImageBuildService.DEFAULT_WALL_CLOCK_SECONDS;
        if (wall <= 0) {
            wall = OciImageBuildService.DEFAULT_WALL_CLOCK_SECONDS;
        }
        wall = Math.max(MIN_WALL_CLOCK_SECONDS, Math.min(MAX_WALL_CLOCK_SECONDS, wall));
        try {
            buildService.submit(new BuildRequest(envId, buildId, ref, displayName, wall));
            ObjectNode out = objectMapper.createObjectNode();
            out.put("accepted", true);
            out.put("buildId", buildId);
            out.put("ref", ref);
            return DaemonCommandOutcome.ok(objectMapper.writeValueAsString(out));
        } catch (Exception ex) {
            log.warn("build-oci-image.failed buildId={} ref={}: {}", buildId, ref, ex.toString());
            String error = "build-oci-image failed: " + message(ex);
            // A failed command outcome alone leaves the image row BUILDING.
            reportRejectedBuild(envId, buildId, ref, error);
            return DaemonCommandOutcome.failed(error);
        }
    }

    /** Posts terminal FAILED for a rejected build. Never throws. */
    private void reportRejectedBuild(String envId, String buildId, String ref, String error) {
        try {
            buildService.reportTerminalFailure(envId, buildId, ref, error);
        } catch (Exception ex) {
            log.warn("build-oci-image terminal failure report skipped buildId={}: {}",
                    buildId, ex.toString());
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
