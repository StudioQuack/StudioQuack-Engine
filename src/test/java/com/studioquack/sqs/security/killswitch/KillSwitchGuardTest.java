package com.studioquack.sqs.security.killswitch;

import com.studioquack.sqs.channel.command.DaemonCommand;
import com.studioquack.sqs.channel.command.DaemonCommandHandler;
import com.studioquack.sqs.channel.command.DaemonCommandOutcome;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KillSwitchGuardTest {

    @TempDir
    Path dataDir;

    @Test
    void latchSurvivesRestartAndRejectsAStaleRevision() {
        byte[] key = key();
        RecordingJobs firstJobs = new RecordingJobs();
        KillSwitchGuard first = new KillSwitchGuard(dataDir, key, firstJobs, ContainmentProbe.noop());
        first.engage("SOFT_PAUSE", 4, "incident window", Instant.parse("2026-12-05T00:00:00Z"));
        assertTrue(first.isHalted());
        assertEquals(1, firstJobs.pauses);

        RecordingJobs secondJobs = new RecordingJobs();
        KillSwitchGuard second = new KillSwitchGuard(dataDir, key, secondJobs, ContainmentProbe.noop());
        assertTrue(second.isHalted());
        assertEquals(4L, second.current().revision());
        assertEquals("SOFT_PAUSE", second.current().mode());
        assertEquals(1, secondJobs.pauses);

        KillSwitchGuard.StaleKillSwitchRevisionException stale = assertThrows(
                KillSwitchGuard.StaleKillSwitchRevisionException.class, () -> second.release(4));
        assertEquals("Error_StaleKillSwitchRevision", stale.getMessage());
        assertTrue(second.isHalted());

        second.release(5);
        assertFalse(second.isHalted());
        KillSwitchGuard third = new KillSwitchGuard(dataDir, key, new RecordingJobs(), ContainmentProbe.noop());
        assertFalse(third.isHalted());
        assertEquals(5L, third.current().revision());
    }

    @Test
    void modesInvokeTheMatchingContainmentCallbacks() {
        byte[] key = key();
        ContainmentProbe soft = new ContainmentProbe();
        KillSwitchGuard paused = new KillSwitchGuard(dataDir.resolve("soft"), key, new RecordingJobs(), soft);
        paused.engage("SOFT_PAUSE", 1, "pause", Instant.parse("2026-12-05T00:00:00Z"));
        assertEquals(0, soft.kills);
        assertEquals(0, soft.revokes);
        assertEquals(0, soft.zeroizes);
        assertFalse(paused.isCommandAdmitted("start-run"));
        assertTrue(paused.isEmergencyCommandAllowed("status"));
        assertTrue(paused.isEmergencyCommandAllowed("kill-switch-release"));
        assertTrue(paused.isEmergencyCommandAllowed("uninstall"));
        assertTrue(paused.isEmergencyCommandAllowed("reinstall"));
        assertTrue(paused.isCommandAdmitted("status"));
        assertTrue(paused.isCommandAdmitted("uninstall"));
        assertFalse(paused.isEmergencyCommandAllowed("start-run"));

        ContainmentProbe hard = new ContainmentProbe();
        KillSwitchGuard stopped = new KillSwitchGuard(dataDir.resolve("hard"), key, new RecordingJobs(), hard);
        stopped.engage("HARD_STOP", 1, "stop", Instant.parse("2026-12-05T00:00:00Z"));
        assertEquals(1, hard.kills);
        assertEquals(1, hard.revokes);
        assertEquals(0, hard.zeroizes);
        assertTrue(stopped.isCommandAdmitted("reinstall"));

        ContainmentProbe isolate = new ContainmentProbe();
        KillSwitchGuard isolated = new KillSwitchGuard(dataDir.resolve("isolate"), key, new RecordingJobs(), isolate);
        isolated.engage("ISOLATE_AND_ZEROIZE", 1, "isolate", Instant.parse("2026-12-05T00:00:00Z"));
        assertEquals(1, isolate.kills);
        assertEquals(1, isolate.revokes);
        assertEquals(1, isolate.zeroizes);
        assertTrue(isolated.isEmergencyCommandAllowed("status"));
        assertFalse(isolated.isCommandAdmitted("status"));
        assertFalse(isolated.isCommandAdmitted("uninstall"));
        assertTrue(isolated.isCommandAdmitted("kill-switch-release"));
    }

    @Test
    void commandHandlersApplyAndRejectStaleRelease() throws Exception {
        KillSwitchGuard guard = new KillSwitchGuard(dataDir.resolve("commands"), key(), new RecordingJobs(),
                ContainmentProbe.noop());
        DaemonCommandHandler engage = KillSwitchCommandHandlers.engageHandler(guard);
        DaemonCommandHandler release = KillSwitchCommandHandlers.releaseHandler(guard);
        DaemonCommandOutcome engaged = engage.handle(new DaemonCommand("c1", "kill-switch-engage", null,
                "{\"mode\":\"SOFT_PAUSE\",\"revision\":2,\"reason\":\"incident window\",\"engagedAt\":\"2026-12-05T00:00:00Z\"}"));
        assertTrue(engaged.succeeded());
        assertTrue(guard.isHalted());

        DaemonCommandOutcome stale = release.handle(new DaemonCommand("c2", "kill-switch-release", null,
                "{\"revision\":2}"));
        assertEquals("failed", stale.status());
        assertEquals("Error_StaleKillSwitchRevision", stale.error());
        assertTrue(guard.isHalted());

        DaemonCommandOutcome released = release.handle(new DaemonCommand("c3", "kill-switch-release", null,
                "{\"revision\":3}"));
        assertTrue(released.succeeded());
        assertFalse(guard.isHalted());
    }

    @Test
    void registryRefusesWorkCommandsWhileKillSwitchIsActiveAndAllowsEmergencyCommands(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path tmp) {
        KillSwitchGuard guard = new KillSwitchGuard(tmp, key(), new RecordingJobs(), ContainmentProbe.noop());
        KillSwitchCommandHandlers factory = new KillSwitchCommandHandlers();
        DaemonCommandHandler engage = factory.killSwitchEngageHandler(guard);
        DaemonCommandHandler release = factory.killSwitchReleaseHandler(guard);
        AtomicInteger runCount = new AtomicInteger();
        DaemonCommandHandler startRun = new DaemonCommandHandler() {
            @Override
            public String type() {
                return "start-run";
            }

            @Override
            public DaemonCommandOutcome handle(DaemonCommand command) {
                runCount.incrementAndGet();
                return DaemonCommandOutcome.ok("started");
            }
        };
        com.studioquack.sqs.channel.command.DaemonCommandRegistry registry =
                new com.studioquack.sqs.channel.command.DaemonCommandRegistry(
                        java.util.List.of(engage, release, startRun));
        registry.setKillSwitchGuard(guard);

        assertTrue(com.studioquack.sqs.channel.command.DaemonCommandRegistry.HEARTBEAT_EMERGENCY_TYPES
                .contains("kill-switch-engage"));
        assertTrue(com.studioquack.sqs.channel.command.DaemonCommandRegistry.HEARTBEAT_EMERGENCY_TYPES
                .contains("kill-switch-release"));

        var engagedRes = registry.dispatch(new DaemonCommand("ks-1", "kill-switch-engage", null,
                "{\"mode\":\"HARD_STOP\",\"revision\":1,\"reason\":\"containment\"}"));
        assertTrue(engagedRes.isPresent());
        assertEquals("ok", engagedRes.get().status());

        var blocked = registry.dispatch(new DaemonCommand("run-1", "start-run", null, "{}"));
        assertTrue(blocked.isPresent());
        assertEquals("failed", blocked.get().status());
        assertTrue(blocked.get().error().contains(KillSwitchGuard.HALTED));
        assertEquals(0, runCount.get());

        var releasedRes = registry.dispatch(new DaemonCommand("ks-2", "kill-switch-release", null,
                "{\"revision\":2}"));
        assertTrue(releasedRes.isPresent());
        assertEquals("ok", releasedRes.get().status());

        var admitted = registry.dispatch(new DaemonCommand("run-2", "start-run", null, "{}"));
        assertTrue(admitted.isPresent());
        assertEquals("ok", admitted.get().status());
        assertEquals(1, runCount.get());
    }

    private static byte[] key() {
        byte[] key = new byte[32];
        for (int i = 0; i < key.length; i++) {
            key[i] = (byte) (i + 1);
        }
        return key;
    }

    static final class RecordingJobs implements KillSwitchGuard.JobAcquisition {
        int pauses;
        int resumes;

        @Override
        public void pause() {
            pauses++;
        }

        @Override
        public void resume() {
            resumes++;
        }
    }

    static final class ContainmentProbe implements KillSwitchGuard.Containment {
        final AtomicInteger killCount = new AtomicInteger();
        final AtomicInteger revokeCount = new AtomicInteger();
        final AtomicInteger zeroizeCount = new AtomicInteger();
        int kills;
        int revokes;
        int zeroizes;

        static ContainmentProbe noop() {
            return new ContainmentProbe();
        }

        @Override
        public void killContainers() {
            kills = killCount.incrementAndGet();
        }

        @Override
        public void revokeHelperTokens() {
            revokes = revokeCount.incrementAndGet();
        }

        @Override
        public void zeroizeChannelIkm() {
            zeroizes = zeroizeCount.incrementAndGet();
        }
    }
}
