package com.studioquack.sqs.security.killswitch;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.channel.ChannelKemIkm;
import com.studioquack.sqs.execution.crypto.ContextKeyProvider;
import com.studioquack.sqs.secrets.OwnerOnlyFiles;
import jakarta.annotation.PreDestroy;
import org.activiti.engine.ProcessEngine;
import org.activiti.engine.impl.asyncexecutor.AsyncExecutor;
import org.activiti.engine.impl.cfg.ProcessEngineConfigurationImpl;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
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
import java.util.Set;
import java.util.function.Supplier;

/**
 * Holds the engine kill switch. An active latch is sealed so a restart keeps the halt.
 */
@Component
public class KillSwitchGuard {

    public static final String STALE_REVISION = "Error_StaleKillSwitchRevision";
    public static final String HALTED = "Error_SystemKillSwitchActive";

    private static final String AAD = "kill-switch";
    private static final int IV_BYTES = 12;
    private static final int TAG_BITS = 128;
    private static final Set<String> EMERGENCY = Set.of(
            "status", "kill-switch-engage", "kill-switch-release", "uninstall", "reinstall");
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final SecureRandom RANDOM = new SecureRandom();

    private final Path file;
    private final Supplier<byte[]> keySupplier;
    private final JobAcquisition jobs;
    private final Containment containment;
    private KillSwitchState state = KillSwitchState.inactive();
    private byte[] key;
    private boolean keyResolved;

    @Autowired
    public KillSwitchGuard(ObjectProvider<ProcessEngine> engines,
                           ObjectProvider<ContextKeyProvider> keys,
                           ObjectProvider<ChannelKemIkm> channelIkm,
                           @Value("${sqs.channel.data-dir:${sqs.data-dir:./data}}") String dataDir) {
        this(Path.of(dataDir == null || dataDir.isBlank() ? "./data" : dataDir),
                () -> resolveKey(keys.getIfAvailable()),
                jobs(engines),
                containment(channelIkm.getIfAvailable()));
    }

    public KillSwitchGuard(Path dataDir, byte[] aesKey, JobAcquisition jobs, Containment containment) {
        this(dataDir, () -> aesKey == null || aesKey.length == 0 ? null : aesKey.clone(), jobs, containment);
    }

    private KillSwitchGuard(Path dataDir, Supplier<byte[]> keySupplier, JobAcquisition jobs, Containment containment) {
        if (dataDir == null) {
            throw new IllegalArgumentException("dataDir is required");
        }
        this.file = dataDir.resolve("config").resolve("kill-switch.aesgcm");
        this.keySupplier = keySupplier == null ? () -> null : keySupplier;
        this.jobs = jobs == null ? JobAcquisition.NOOP : jobs;
        this.containment = containment == null ? Containment.NOOP : containment;
        load();
    }

    public synchronized KillSwitchState current() {
        return state;
    }

    public synchronized boolean isHalted() {
        return state.active();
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

    public synchronized KillSwitchState engage(String mode, long revision, String reason, Instant engagedAt) {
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
        apply(next);
        return state;
    }

    public synchronized KillSwitchState release(long revision) {
        if (revision <= state.revision()) {
            throw new StaleKillSwitchRevisionException();
        }
        KillSwitchState next = new KillSwitchState(false, state.mode(), revision, state.reason(), state.engagedAt());
        persist(next);
        state = next;
        jobs.resume();
        return state;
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
                    apply(state);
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
        apply(state);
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

    private void apply(KillSwitchState next) {
        jobs.pause();
        if (!next.active()) {
            return;
        }
        if ("HARD_STOP".equals(next.mode()) || "ISOLATE_AND_ZEROIZE".equals(next.mode())) {
            containment.killContainers();
            containment.revokeHelperTokens();
        }
        if ("ISOLATE_AND_ZEROIZE".equals(next.mode())) {
            containment.zeroizeChannelIkm();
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

    private static Containment containment(ChannelKemIkm ikm) {
        return new Containment() {
            @Override
            public void zeroizeChannelIkm() {
                if (ikm == null) {
                    return;
                }
                ikm.install(ikm.envId(), new byte[0]);
            }
        };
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

        default void zeroizeChannelIkm() {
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
