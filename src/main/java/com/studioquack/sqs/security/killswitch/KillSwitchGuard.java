package com.studioquack.sqs.security.killswitch;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.builtinlib.BuiltinNodeLibraryManager;
import com.studioquack.sqs.execution.crypto.ContextKeyProvider;
import com.studioquack.sqs.runtime.DispatchExecutionRegistry;
import com.studioquack.sqs.runtime.RunTerminationService;
import com.studioquack.sqs.sandbox.helperchan.HelperRequestRouter;
import com.studioquack.sqs.sandbox.stateful.StatefulInstance;
import com.studioquack.sqs.sandbox.stateful.StatefulInstanceManager;
import com.studioquack.sqs.sandbox.warmpool.WarmPool;
import com.studioquack.sqs.secrets.OwnerOnlyFiles;
import jakarta.annotation.PreDestroy;
import org.activiti.engine.ProcessEngine;
import org.activiti.engine.impl.asyncexecutor.AsyncExecutor;
import org.activiti.engine.impl.cfg.ProcessEngineConfigurationImpl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashSet;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Holds the engine kill switch. An active latch is sealed so a restart keeps the halt.
 */
@Component
public class KillSwitchGuard {

    public static final String STALE_REVISION = "Error_StaleKillSwitchRevision";
    public static final String HALTED = "Error_SystemKillSwitchActive";
    public static final String KILL_REASON = "killed by a hard stop";

    private static final String AAD = "kill-switch";
    private static final int IV_BYTES = 12;
    private static final int TAG_BITS = 128;
    private static final Set<String> EMERGENCY = Set.of(
            "status", "kill-switch-engage", "kill-switch-release", "uninstall", "reinstall");
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final Logger log = LoggerFactory.getLogger(KillSwitchGuard.class);

    private final Path file;
    private final Supplier<byte[]> keySupplier;
    private final JobAcquisition jobs;
    private final Containment containment;
    private final ObjectProvider<WarmPool> warmPools;
    private final ObjectProvider<BuiltinNodeLibraryManager> libraries;
    private boolean containmentPending;
    private KillSwitchState state = KillSwitchState.inactive();
    private byte[] key;
    private boolean keyResolved;

    @Autowired
    public KillSwitchGuard(ObjectProvider<ProcessEngine> engines,
                           ObjectProvider<ContextKeyProvider> keys,
                           ObjectProvider<DispatchExecutionRegistry> runs,
                           ObjectProvider<RunTerminationService> termination,
                           ObjectProvider<WarmPool> warmPools,
                           ObjectProvider<StatefulInstanceManager> stateful,
                           ObjectProvider<HelperRequestRouter> helpers,
                           ObjectProvider<BuiltinNodeLibraryManager> libraries,
                           @Value("${sqs.channel.data-dir:${sqs.data-dir:./data}}") String dataDir) {
        this(Path.of(dataDir == null || dataDir.isBlank() ? "./data" : dataDir),
                () -> resolveKey(keys.getIfAvailable()),
                jobs(engines),
                new RunningWork(runs, termination, warmPools, stateful, helpers),
                warmPools,
                libraries);
    }

    public KillSwitchGuard(Path dataDir, byte[] aesKey, JobAcquisition jobs, Containment containment) {
        this(dataDir, () -> aesKey == null || aesKey.length == 0 ? null : aesKey.clone(), jobs, containment,
                null, null);
    }

    private KillSwitchGuard(Path dataDir, Supplier<byte[]> keySupplier, JobAcquisition jobs, Containment containment,
                            ObjectProvider<WarmPool> warmPools, ObjectProvider<BuiltinNodeLibraryManager> libraries) {
        if (dataDir == null) {
            throw new IllegalArgumentException("dataDir is required");
        }
        this.file = dataDir.resolve("config").resolve("kill-switch.aesgcm");
        this.keySupplier = keySupplier == null ? () -> null : keySupplier;
        this.jobs = jobs == null ? JobAcquisition.NOOP : jobs;
        this.containment = containment == null ? Containment.NOOP : containment;
        this.warmPools = warmPools;
        this.libraries = libraries;
        load();
    }

    public synchronized KillSwitchState current() {
        return state;
    }

    public synchronized boolean isHalted() {
        return state.active();
    }

    /** True while a hard stop is active, including isolation. */
    public synchronized boolean hardStopActive() {
        return state.active() && isHard(state.mode());
    }

    /** True for the recovery commands that stay reachable during pause and hard stop. */
    public boolean isEmergencyCommandAllowed(String type) {
        return type != null && EMERGENCY.contains(type);
    }

    /**
     * Admits a command. Isolation keeps only {@code kill-switch-release} so the latch can still be cleared.
     */
    public synchronized boolean isCommandAdmitted(String type) {
        if (!state.active()) {
            return true;
        }
        if (state.isolates()) {
            return "kill-switch-release".equals(type);
        }
        return isEmergencyCommandAllowed(type);
    }

    public KillSwitchState engage(String mode, long revision, String reason, Instant engagedAt) {
        KillSwitchState result;
        boolean contain;
        synchronized (this) {
            requireMode(mode);
            if (revision <= state.revision()) {
                throw new StaleKillSwitchRevisionException();
            }
            if (reason == null || reason.isBlank()) {
                throw new IllegalArgumentException("kill switch reason is required");
            }
            KillSwitchState next = new KillSwitchState(true, mode, revision, reason.trim(),
                    engagedAt == null ? Instant.now() : engagedAt);
            persist(next);
            state = next;
            pauseJobs();
            contain = isHard(next.mode());
            containmentPending = contain;
            result = state;
        }
        if (contain) {
            containNow();
        }
        return result;
    }

    public KillSwitchState release(long revision) {
        KillSwitchState result;
        boolean refill;
        synchronized (this) {
            if (revision <= state.revision()) {
                throw new StaleKillSwitchRevisionException();
            }
            refill = state.active() && isHard(state.mode());
            KillSwitchState next = new KillSwitchState(false, state.mode(), revision, state.reason(), state.engagedAt());
            persist(next);
            state = next;
            containmentPending = false;
            try {
                jobs.resume();
            } catch (RuntimeException ex) {
                log.warn("kill switch: job acquisition was not resumed");
            }
            result = state;
        }
        if (refill) {
            refillAfterRelease();
        }
        return result;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void containAfterReady() {
        Thread thread = new Thread(this::containNow, "kill-switch-contain");
        thread.setDaemon(true);
        thread.start();
    }

    @PreDestroy
    void shutdown() {
        if (key != null) {
            Arrays.fill(key, (byte) 0);
        }
    }

    private byte[] key() {
        if (!keyResolved) {
            byte[] resolved = keySupplier.get();
            if (resolved == null || resolved.length == 0) {
                key = null;
            } else {
                key = resolved.clone();
                Arrays.fill(resolved, (byte) 0);
            }
            keyResolved = true;
        }
        return key;
    }

    private void load() {
        if (!Files.isRegularFile(file)) {
            return;
        }
        if (key() == null) {
            failClosedUnreadable();
            return;
        }
        try {
            byte[] wire = Files.readAllBytes(file);
            if (wire.length <= IV_BYTES) {
                failClosedUnreadable();
                return;
            }
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(key(), "AES"),
                    new GCMParameterSpec(TAG_BITS, wire, 0, IV_BYTES));
            cipher.updateAAD(AAD.getBytes(StandardCharsets.UTF_8));
            byte[] plain = cipher.doFinal(wire, IV_BYTES, wire.length - IV_BYTES);
            try {
                Sealed body = JSON.readValue(plain, Sealed.class);
                if (body == null || body.revision < 0) {
                    failClosedUnreadable();
                    return;
                }
                Instant engagedAt = body.engagedAt == null || body.engagedAt.isBlank()
                        ? null : Instant.parse(body.engagedAt);
                state = new KillSwitchState(body.active, body.mode, body.revision, body.reason, engagedAt);
                if (state.active()) {
                    pauseJobs();
                    containmentPending = isHard(state.mode());
                }
            } finally {
                Arrays.fill(plain, (byte) 0);
            }
        } catch (Exception ex) {
            failClosedUnreadable();
        }
    }

    private void failClosedUnreadable() {
        state = new KillSwitchState(true, "HARD_STOP", state.revision(), "unreadable", Instant.EPOCH);
        pauseJobs();
        containmentPending = true;
    }

    private void pauseJobs() {
        try {
            jobs.pause();
        } catch (RuntimeException ex) {
            log.warn("kill switch: job acquisition was not paused");
        }
    }

    void containNow() {
        synchronized (this) {
            if (!containmentPending) {
                return;
            }
            containmentPending = false;
        }
        containment.killContainers();
        containment.revokeHelperTokens();
    }

    private void refillAfterRelease() {
        Thread thread = new Thread(this::refill, "kill-switch-refill");
        thread.setDaemon(true);
        thread.start();
    }

    private void refill() {
        WarmPool pool = warmPools == null ? null : warmPools.getIfAvailable();
        if (pool != null) {
            try {
                pool.reconcile();
            } catch (RuntimeException ex) {
                log.warn("kill switch: warm pool did not refill");
            }
        }
        BuiltinNodeLibraryManager library = libraries == null ? null : libraries.getIfAvailable();
        if (library != null) {
            try {
                library.resumeAfterHalt();
            } catch (RuntimeException ex) {
                log.warn("kill switch: node library was not restarted");
            }
        }
    }

    private static boolean isHard(String mode) {
        return "HARD_STOP".equals(mode) || "ISOLATE_AND_ZEROIZE".equals(mode);
    }

    private void persist(KillSwitchState next) {
        if (key() == null) {
            throw new IllegalStateException("kill switch state could not be sealed");
        }
        byte[] plain = null;
        try {
            Sealed body = new Sealed();
            body.active = next.active();
            body.mode = next.mode();
            body.revision = next.revision();
            body.reason = next.reason();
            body.engagedAt = next.engagedAt() == null ? null : next.engagedAt().toString();
            plain = JSON.writeValueAsBytes(body);
            byte[] iv = new byte[IV_BYTES];
            RANDOM.nextBytes(iv);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(key(), "AES"), new GCMParameterSpec(TAG_BITS, iv));
            cipher.updateAAD(AAD.getBytes(StandardCharsets.UTF_8));
            byte[] ct = cipher.doFinal(plain);
            byte[] wire = new byte[iv.length + ct.length];
            System.arraycopy(iv, 0, wire, 0, iv.length);
            System.arraycopy(ct, 0, wire, iv.length, ct.length);
            OwnerOnlyFiles.writeAtomic(file, wire);
        } catch (Exception ex) {
            throw new IllegalStateException("kill switch state could not be sealed");
        } finally {
            if (plain != null) {
                Arrays.fill(plain, (byte) 0);
            }
        }
    }

    private static void requireMode(String mode) {
        if (!"SOFT_PAUSE".equals(mode) && !"HARD_STOP".equals(mode) && !"ISOLATE_AND_ZEROIZE".equals(mode)) {
            throw new IllegalArgumentException("kill switch mode is refused");
        }
    }

    private static byte[] resolveKey(ContextKeyProvider provider) {
        if (provider == null) {
            return null;
        }
        try {
            String encoded = provider.contextEncryptionKeyBase64();
            if (encoded == null || encoded.isBlank()) {
                return null;
            }
            byte[] key = Base64.getDecoder().decode(encoded.trim());
            if (key.length != 16 && key.length != 24 && key.length != 32) {
                Arrays.fill(key, (byte) 0);
                return null;
            }
            return key;
        } catch (RuntimeException ex) {
            return null;
        }
    }

    private static JobAcquisition jobs(ObjectProvider<ProcessEngine> engines) {
        return new JobAcquisition() {
            @Override
            public void pause() {
                AsyncExecutor executor = executor(engines);
                if (executor != null && executor.isActive()) {
                    executor.shutdown();
                }
            }

            @Override
            public void resume() {
                AsyncExecutor executor = executor(engines);
                if (executor != null && !executor.isActive()) {
                    executor.start();
                }
            }
        };
    }

    private static AsyncExecutor executor(ObjectProvider<ProcessEngine> engines) {
        if (engines == null) {
            return null;
        }
        ProcessEngine engine = engines.getIfAvailable();
        if (engine != null && engine.getProcessEngineConfiguration() instanceof ProcessEngineConfigurationImpl cfg) {
            return cfg.getAsyncExecutor();
        }
        return null;
    }

    /** Stops in-flight runs, warm sandboxes and stateful containers, and revokes helper bearers. */
    static final class RunningWork implements Containment {
        private final ObjectProvider<DispatchExecutionRegistry> runs;
        private final ObjectProvider<RunTerminationService> termination;
        private final ObjectProvider<WarmPool> warmPools;
        private final ObjectProvider<StatefulInstanceManager> stateful;
        private final ObjectProvider<HelperRequestRouter> helpers;
        private int runsStopped;
        private int warmStopped;
        private int statefulStopped;

        RunningWork(ObjectProvider<DispatchExecutionRegistry> runs,
                    ObjectProvider<RunTerminationService> termination,
                    ObjectProvider<WarmPool> warmPools,
                    ObjectProvider<StatefulInstanceManager> stateful,
                    ObjectProvider<HelperRequestRouter> helpers) {
            this.runs = runs;
            this.termination = termination;
            this.warmPools = warmPools;
            this.stateful = stateful;
            this.helpers = helpers;
        }

        @Override
        public void killContainers() {
            runsStopped = 0;
            warmStopped = 0;
            statefulStopped = 0;
            try {
                DispatchExecutionRegistry registry = runs == null ? null : runs.getIfAvailable();
                RunTerminationService terminator = termination == null ? null : termination.getIfAvailable();
                if (registry != null && terminator != null) {
                    runsStopped = stopInFlightRuns(registry::processInstancesInFlight,
                            id -> terminator.terminate(id, KILL_REASON));
                }
            } catch (RuntimeException ex) {
                log.warn("kill switch: in-flight runs were not stopped");
            }
            WarmPool pool = warmPools == null ? null : warmPools.getIfAvailable();
            if (pool != null) {
                try {
                    warmStopped = pool.drain();
                } catch (RuntimeException ex) {
                    log.warn("kill switch: warm sandboxes were not stopped");
                }
            }
            StatefulInstanceManager manager = stateful == null ? null : stateful.getIfAvailable();
            if (manager == null) {
                return;
            }
            try {
                Set<String> tracked = new HashSet<>();
                for (StatefulInstance inst : manager.inventory()) {
                    if (inst == null) {
                        continue;
                    }
                    if (inst.containerName() != null) {
                        tracked.add(inst.containerName());
                    }
                    if (inst.isRunning() || (inst.containerId() != null && !inst.containerId().isBlank())) {
                        manager.stop(inst.envId(), inst.instanceId());
                        statefulStopped++;
                    }
                }
                for (StatefulInstanceManager.StatefulContainerView view : manager.listStatefulContainers()) {
                    if (view == null || !view.running() || view.name() == null || view.name().isBlank()
                            || tracked.contains(view.name())) {
                        continue;
                    }
                    manager.stopByContainerName(view.name());
                    statefulStopped++;
                }
            } catch (RuntimeException ex) {
                log.warn("kill switch: stateful instances were not stopped");
            }
        }

        @Override
        public void revokeHelperTokens() {
            int tokens = 0;
            HelperRequestRouter router = helpers == null ? null : helpers.getIfAvailable();
            if (router != null) {
                try {
                    tokens = router.revokeAll();
                } catch (RuntimeException ex) {
                    log.warn("kill switch: helper tokens were not revoked");
                }
            }
            log.info("kill switch: stopped runs={} warmSandboxes={} statefulInstances={} helperTokens={}",
                    runsStopped, warmStopped, statefulStopped, tokens);
        }
    }

    static int stopInFlightRuns(Supplier<Set<String>> inflight, Consumer<String> terminate) {
        int stopped = 0;
        boolean failed = false;
        Set<String> seen = new HashSet<>();
        for (int pass = 0; pass < 3 && !failed; pass++) {
            Set<String> ids;
            try {
                ids = inflight.get();
            } catch (RuntimeException ex) {
                failed = true;
                break;
            }
            if (ids == null || ids.isEmpty()) {
                break;
            }
            Set<String> pending = new HashSet<>(ids);
            pending.removeAll(seen);
            if (pending.isEmpty()) {
                break;
            }
            for (String id : pending) {
                seen.add(id);
                try {
                    terminate.accept(id);
                    stopped++;
                } catch (RuntimeException ex) {
                    failed = true;
                }
            }
        }
        if (failed) {
            log.warn("kill switch: in-flight runs were not stopped");
        }
        return stopped;
    }

    /** Pauses and resumes async job acquisition. */
    public interface JobAcquisition {
        JobAcquisition NOOP = new JobAcquisition() {
            @Override
            public void pause() {
            }

            @Override
            public void resume() {
            }
        };

        void pause();

        void resume();
    }

    /** Optional hard-stop and isolation actions. Missing callbacks do nothing. */
    public interface Containment {
        Containment NOOP = new Containment() {
        };

        default void killContainers() {
        }

        default void revokeHelperTokens() {
        }
    }

    public static final class StaleKillSwitchRevisionException extends IllegalStateException {
        public StaleKillSwitchRevisionException() {
            super(STALE_REVISION);
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    static final class Sealed {
        public boolean active;
        public String mode;
        public long revision;
        public String reason;
        public String engagedAt;
    }
}
