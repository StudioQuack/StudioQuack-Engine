package com.studioquack.sqs.channel.command;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Zero-PHI draft keys recorded on the overlay lane must admit the matching heartbeat start-run.
 */
class DaemonCommandRegistryTest {

    private static final String DEPLOY = """
            {"workflowId":"wf-1","version":1,"name":"temp","ephemeral":true,"draftToken":"tok123",
             "nodes":[
               {"id":"s1","data":{"bpmnType":"start.event","label":"Start"}},
               {"id":"e1","data":{"bpmnType":"end.event","label":"End"}}
             ],
             "edges":[{"id":"ed1","source":"s1","target":"e1"}],
             "nodeScripts":[],"nodeImages":[]}
            """;

    private static final String MATCHING_START = """
            {"workflowExecutionId":"run-1","processKey":"Process_wf-1__draft_tok123",
             "seedVars":{},"seedContext":{"workflowExecutionId":"run-1","workflowId":"wf-1","inDesign":true},
             "logMode":"STREAM"}
            """;

    @Test
    void overlayAcceptRecordsDraftKeyForHeartbeatStartRun() {
        AtomicInteger deploys = new AtomicInteger();
        DaemonCommandRegistry reg = registry(deploys);

        var refused = reg.refuseIfNotAdmitted(
                command("d-accept", "deploy", DEPLOY), DaemonCommandRegistry.INBOUND_OVERLAY);
        assertTrue(refused.isEmpty());
        assertEquals(0, deploys.get());

        var start = reg.dispatch(command("s-ok", "start-run", MATCHING_START),
                DaemonCommandRegistry.INBOUND_HEARTBEAT).orElseThrow();
        assertEquals("ok", start.status());

        var mismatch = reg.dispatch(command("s-miss", "start-run", """
                {"workflowExecutionId":"run-x","processKey":"Process_other__draft_nope","seedVars":{}}
                """), DaemonCommandRegistry.INBOUND_HEARTBEAT).orElseThrow();
        assertEquals("failed", mismatch.status());
        assertTrue(mismatch.error().contains(DaemonCommandRegistry.ERROR_EMERGENCY_ONLY_CHANNEL));

        var scripted = reg.dispatch(command("s-script", "start-run", """
                {"workflowExecutionId":"run-s","processKey":"Process_wf-1__draft_tok123",
                 "seedVars":{},"seedContext":{"nodes":[{"script":"print(1)"}]}}
                """), DaemonCommandRegistry.INBOUND_HEARTBEAT).orElseThrow();
        assertEquals("failed", scripted.status());
        assertTrue(scripted.error().contains(DaemonCommandRegistry.ERROR_EMERGENCY_ONLY_CHANNEL));
    }

    @Test
    void overlayDispatchRecordsDraftKeyForHeartbeatStartRun() {
        DaemonCommandRegistry reg = registry(new AtomicInteger());
        var deploy = reg.dispatch(command("d-run", "deploy", DEPLOY),
                DaemonCommandRegistry.INBOUND_OVERLAY).orElseThrow();
        assertEquals("ok", deploy.status());
        var start = reg.dispatch(command("s-run", "start-run", MATCHING_START),
                DaemonCommandRegistry.INBOUND_HEARTBEAT).orElseThrow();
        assertEquals("ok", start.status());
    }

    private static DaemonCommandRegistry registry(AtomicInteger deploys) {
        DaemonCommandHandler deploy = new DaemonCommandHandler() {
            @Override public String type() { return "deploy"; }
            @Override public DaemonCommandOutcome handle(DaemonCommand command) {
                deploys.incrementAndGet();
                return DaemonCommandOutcome.ok("{}");
            }
        };
        DaemonCommandHandler start = new DaemonCommandHandler() {
            @Override public String type() { return "start-run"; }
            @Override public DaemonCommandOutcome handle(DaemonCommand command) {
                return DaemonCommandOutcome.ok("{}");
            }
        };
        return new DaemonCommandRegistry(List.of(deploy, start), 60_000L, true);
    }

    private static DaemonCommand command(String id, String type, String payload) {
        return new DaemonCommand(id, type, "2026-11-22T10:00:00Z", payload);
    }
}
