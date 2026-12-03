package com.studioquack.sqs.channel.command;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.studioquack.common.security.envelope.Direction;
import com.studioquack.common.security.envelope.EnvelopeCrypto;
import com.studioquack.common.security.envelope.SecureEnvelope;
import com.studioquack.sqs.channel.ChannelKemIkm;
import com.studioquack.sqs.engine.update.DaemonBuild;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CommandEnvelopeTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String ENV_ID = "env-test-1";
    private static final byte[] IKM = new byte[32];

    static {
        for (int i = 0; i < IKM.length; i++) {
            IKM[i] = (byte) (0x31 + i);
        }
    }

    private static ChannelKemIkm kemIkm() {
        return new ChannelKemIkm() {
            @Override
            public String envId() {
                return ENV_ID;
            }

            @Override
            public byte[] ikmOrNull() {
                return IKM.clone();
            }
        };
    }

    private static DaemonCommand signedCommand(String id, String type, String payload) {
        String issuedAt = Instant.now().toString();
        String mac = EnvelopeCrypto.macCommand(IKM, ENV_ID, id, type, issuedAt, payload);
        return new DaemonCommand(id, type, issuedAt, payload, mac);
    }

    private static String sealPayload(String envId, String commandId, String type, String plaintext) throws Exception {
        SecureEnvelope env = EnvelopeCrypto.seal(
                IKM, Direction.BE_TO_AGENT, envId, "cmd:" + commandId + ":" + type,
                plaintext.getBytes(StandardCharsets.UTF_8));
        ObjectNode wrapper = JSON.createObjectNode();
        wrapper.set(DaemonCommandRegistry.COMMAND_ENVELOPE_FIELD, JSON.valueToTree(env));
        return JSON.writeValueAsString(wrapper);
    }

    @Test
    void daemonBuildAdvertisesCommandEnvelopeSupport() {
        Map<String, Object> snap = DaemonBuild.snapshot();
        assertEquals(Boolean.TRUE, snap.get("commandEnvelope"));
    }

    @Test
    void unwrapsValidSealedCommandAndMarksSealingActive() throws Exception {
        AtomicReference<String> seenPayload = new AtomicReference<>();
        DaemonCommandHandler deployHandler = new DaemonCommandHandler() {
            @Override
            public String type() {
                return "deploy";
            }

            @Override
            public DaemonCommandOutcome handle(DaemonCommand command) {
                seenPayload.set(command.payload());
                return DaemonCommandOutcome.ok("deployed");
            }
        };
        DaemonCommandRegistry registry = new DaemonCommandRegistry(
                List.of(deployHandler), 60_000L, false, kemIkm(), null);
        assertFalse(registry.isBackendCommandEnvelopeActive());

        String plaintext = "{\"workflowId\":\"wf-1\",\"nodes\":[]}";
        String sealedWire = sealPayload(ENV_ID, "cmd-1", "deploy", plaintext);
        Optional<DaemonCommandResult> result = registry.dispatch(
                signedCommand("cmd-1", "deploy", sealedWire), DaemonCommandRegistry.INBOUND_OVERLAY);

        assertTrue(result.isPresent());
        assertEquals("ok", result.get().status());
        assertEquals(plaintext, seenPayload.get());
        assertTrue(registry.isBackendCommandEnvelopeActive());
    }

    @Test
    void rejectsTamperedOrMismatchedCommandEnvelope() throws Exception {
        AtomicReference<String> seenPayload = new AtomicReference<>();
        DaemonCommandHandler deployHandler = new DaemonCommandHandler() {
            @Override
            public String type() {
                return "deploy";
            }

            @Override
            public DaemonCommandOutcome handle(DaemonCommand command) {
                seenPayload.set(command.payload());
                return DaemonCommandOutcome.ok("deployed");
            }
        };
        DaemonCommandRegistry registry = new DaemonCommandRegistry(
                List.of(deployHandler), 60_000L, false, kemIkm(), null);

        // Sealed for cmd-A but replayed under cmd-B (AAD mismatch).
        String wrongIdWire = sealPayload(ENV_ID, "cmd-A", "deploy", "{\"workflowId\":\"wf-1\"}");
        DaemonCommandResult res1 = registry.dispatch(
                signedCommand("cmd-B", "deploy", wrongIdWire), DaemonCommandRegistry.INBOUND_OVERLAY).orElseThrow();
        assertEquals("failed", res1.status());
        assertTrue(res1.error().contains(DaemonCommandRegistry.ERROR_ENVELOPE_REJECTED), res1.error());
        assertNull(seenPayload.get());

        // Sealed for another envId.
        String wrongEnvWire = sealPayload("env-other", "cmd-C", "deploy", "{\"workflowId\":\"wf-1\"}");
        DaemonCommandResult res2 = registry.dispatch(
                signedCommand("cmd-C", "deploy", wrongEnvWire), DaemonCommandRegistry.INBOUND_OVERLAY).orElseThrow();
        assertEquals("failed", res2.status());
        assertTrue(res2.error().contains(DaemonCommandRegistry.ERROR_ENVELOPE_REJECTED), res2.error());
        assertNull(seenPayload.get());
    }

    @Test
    void refusesUnsealedDispatchCommandOnceSealingIsConfirmedActive() {
        AtomicReference<String> seenPayload = new AtomicReference<>();
        DaemonCommandHandler startRunHandler = new DaemonCommandHandler() {
            @Override
            public String type() {
                return "start-run";
            }

            @Override
            public DaemonCommandOutcome handle(DaemonCommand command) {
                seenPayload.set(command.payload());
                return DaemonCommandOutcome.ok("started");
            }
        };
        DaemonCommandHandler statusHandler = new DaemonCommandHandler() {
            @Override
            public String type() {
                return "status";
            }

            @Override
            public DaemonCommandOutcome handle(DaemonCommand command) {
                return DaemonCommandOutcome.ok("alive");
            }
        };
        DaemonCommandRegistry registry = new DaemonCommandRegistry(
                List.of(startRunHandler, statusHandler), 60_000L, false, kemIkm(), null);
        registry.markBackendCommandEnvelopeActive(true);

        DaemonCommandResult refused = registry.dispatch(
                signedCommand("cmd-plain", "start-run", "{\"workflowExecutionId\":\"run-1\"}"),
                DaemonCommandRegistry.INBOUND_OVERLAY).orElseThrow();
        assertEquals("failed", refused.status());
        assertTrue(refused.error().contains(DaemonCommandRegistry.ERROR_ENVELOPE_REQUIRED), refused.error());
        assertNull(seenPayload.get());

        // No-payload recovery/status commands remain admitted.
        DaemonCommandResult statusRes = registry.dispatch(
                signedCommand("cmd-status", "status", null),
                DaemonCommandRegistry.INBOUND_HEARTBEAT).orElseThrow();
        assertEquals("ok", statusRes.status());
    }
}
