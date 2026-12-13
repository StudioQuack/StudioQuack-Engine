package com.studioquack.sqs.security.killswitch;

import com.studioquack.sqs.builtinlib.BuiltinNodeLibraryManager;
import com.studioquack.sqs.channel.command.DaemonCommand;
import com.studioquack.sqs.channel.command.DaemonCommandHandler;
import com.studioquack.sqs.channel.command.DaemonCommandOutcome;
import com.studioquack.sqs.execution.crypto.ContextKeyProvider;
import com.studioquack.sqs.runtime.DispatchExecutionRegistry;
import com.studioquack.sqs.runtime.RunTerminationService;
import com.studioquack.sqs.sandbox.helperchan.HelperRequestRouter;
import com.studioquack.sqs.sandbox.stateful.StatefulInstanceManager;
import com.studioquack.sqs.sandbox.warmpool.WarmPool;
import org.activiti.engine.ProcessEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.MapPropertySource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;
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
        stopped.release(2);
        assertEquals(1, hard.kills, "a release does not stop sandboxes again");
        assertTrue(stopped.isCommandAdmitted("reinstall"));

        ContainmentProbe isolate = new ContainmentProbe();
        KillSwitchGuard isolated = new KillSwitchGuard(dataDir.resolve("isolate"), key, new RecordingJobs(), isolate);
        isolated.engage("ISOLATE_AND_ZEROIZE", 1, "isolate", Instant.parse("2026-12-05T00:00:00Z"));
        assertEquals(1, isolate.kills);
        assertEquals(1, isolate.revokes);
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

    @Test
    void restartWithAnActiveLatchStopsOnlyAfterReady() {
        byte[] key = key();
        Path dir = dataDir.resolve("restart");
        ContainmentProbe firstProbe = new ContainmentProbe();
        KillSwitchGuard first = new KillSwitchGuard(dir, key, new RecordingJobs(), firstProbe);
        first.engage("HARD_STOP", 1, "stop", Instant.parse("2026-12-05T00:00:00Z"));
        assertEquals(1, firstProbe.kills);

        ContainmentProbe secondProbe = new ContainmentProbe();
        KillSwitchGuard second = new KillSwitchGuard(dir, key, new RecordingJobs(), secondProbe);
        assertTrue(second.hardStopActive());
        assertTrue(second.isCommandAdmitted("status"));
        assertTrue(second.isCommandAdmitted("kill-switch-release"));
        assertFalse(second.isCommandAdmitted("start-run"));
        assertEquals(0, secondProbe.kills);
        second.containNow();
        assertEquals(1, secondProbe.kills);
        assertEquals(1, secondProbe.revokes);
    }

    @Test
    void unreadableLatchFinishesStarting() throws Exception {
        Path dir = dataDir.resolve("unreadable");
        Files.createDirectories(dir.resolve("config"));
        Files.write(dir.resolve("config").resolve("kill-switch.aesgcm"), new byte[]{1, 2, 3, 4, 5});
        ContainmentProbe probe = new ContainmentProbe();
        KillSwitchGuard guard = new KillSwitchGuard(dir, key(), new RecordingJobs(), probe);
        assertTrue(guard.hardStopActive());
        assertTrue(guard.isCommandAdmitted("status"));
        assertTrue(guard.isCommandAdmitted("kill-switch-release"));
        assertEquals(0, probe.kills);
        guard.containNow();
        assertEquals(1, probe.kills);
    }

    @Test
    void springContextStartsWhileAHardStopLatchIsActive() {
        byte[] key = key();
        Path dir = dataDir.resolve("spring");
        new KillSwitchGuard(dir, key, KillSwitchGuard.JobAcquisition.NOOP, ContainmentProbe.noop())
                .engage("HARD_STOP", 1, "stop", Instant.parse("2026-12-05T00:00:00Z"));
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
            ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("latch",
                    Map.of("sqs.channel.data-dir", dir.toString(),
                            "sqs.killswitch.key", Base64.getEncoder().encodeToString(key))));
            ctx.register(SpringLatch.class);
            ctx.refresh();
            KillSwitchGuard guard = ctx.getBean(KillSwitchGuard.class);
            assertTrue(guard.hardStopActive());
            assertTrue(guard.isCommandAdmitted("status"));
            assertTrue(guard.isCommandAdmitted("kill-switch-release"));
            assertFalse(guard.isCommandAdmitted("start-run"));
        }
    }

    @Test
    void hardStopStopsEachInFlightRunOnce() {
        java.util.List<String> stopped = new java.util.ArrayList<>();
        java.util.concurrent.atomic.AtomicInteger calls = new java.util.concurrent.atomic.AtomicInteger();
        int n = KillSwitchGuard.stopInFlightRuns(() -> {
            int call = calls.getAndIncrement();
            if (call == 0) {
                return new java.util.LinkedHashSet<>(java.util.List.of("a"));
            }
            if (call == 1) {
                return new java.util.LinkedHashSet<>(java.util.List.of("a", "b"));
            }
            return java.util.Set.of();
        }, stopped::add);
        assertEquals(2, n);
        assertEquals(java.util.Set.of("a", "b"), java.util.Set.copyOf(stopped));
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
        int kills;
        int revokes;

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
    }

    @Configuration
    static class SpringLatch {
        @Bean
        ContextKeyProvider contextKeyProvider(@Value("${sqs.killswitch.key}") String encoded) {
            return () -> encoded;
        }

        @Bean
        KillSwitchGuard killSwitchGuard(ObjectProvider<ProcessEngine> engines,
                                        ObjectProvider<ContextKeyProvider> keys,
                                        ObjectProvider<DispatchExecutionRegistry> runs,
                                        ObjectProvider<RunTerminationService> termination,
                                        ObjectProvider<WarmPool> warmPools,
                                        ObjectProvider<StatefulInstanceManager> stateful,
                                        ObjectProvider<HelperRequestRouter> helpers,
                                        ObjectProvider<BuiltinNodeLibraryManager> libraries,
                                        @Value("${sqs.channel.data-dir}") String dataDir) {
            return new KillSwitchGuard(engines, keys, runs, termination, warmPools, stateful, helpers,
                    libraries, dataDir);
        }
    }
}
