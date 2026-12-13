package com.studioquack.sqs.engine.update;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.engine.halt.ExecutionHaltGuard;
import com.studioquack.sqs.maintenance.DaemonLifecycleService;
import com.studioquack.sqs.maintenance.ServiceManagerDetector.ServiceManager;
import com.studioquack.sqs.release.ReleaseHttpClient;
import com.studioquack.sqs.release.ReleaseSignatureVerifier;
import com.studioquack.sqs.runtime.DispatchExecutionRegistry;
import com.studioquack.sqs.runtime.RunTerminationService;
import com.studioquack.sqs.secrets.OwnerOnlyFiles;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.activiti.engine.ProcessEngine;
import org.activiti.engine.impl.asyncexecutor.AsyncExecutor;
import org.activiti.engine.impl.cfg.ProcessEngineConfigurationImpl;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;

/**
 * In-place boot-jar swap. Closes intake first so new starts stay on the control
 * plane queue, downloads and verifies the release, kills every run that still has
 * a node in flight (the operator confirmed this in Engine Settings), then hands the
 * verified jar to the supervisor. A token that finishes a node meanwhile is parked
 * by the park listener and continues on the next boot; message and timer waits are
 * persisted and survive the restart untouched. Waiting for nodes to finish was
 * dropped on purpose: one long or stuck node held every update for hours.
 * The manifest signature is checked before the jar sha256; a bad signature
 * aborts the update before anything is killed.
 *
 * <p>Hand-over goes through {@link DaemonLifecycleService#relaunch}, the same path
 * as restart, and never stops the supervisor from inside its own process tree (the
 * earlier helpers did, and were killed with it). The jar is staged as
 * {@code <jar>.new}. Under systemd ({@code Restart=on-failure}) and launchd
 * ({@code KeepAlive}) this process exits with {@link #RELAUNCH_EXIT_CODE} and the
 * launcher swaps it in before the JVM opens it, restoring {@code <jar>.previous}
 * if the new jar fails three boots. A Windows scheduled task (Windows locks a
 * running jar) and installs no supervisor watches hand over to the detached
 * {@code DaemonRelauncher}. Whether anything can start the process again is
 * checked before the download, so such a host never drains for nothing.
 */
@Slf4j
@Component
public class DaemonUpdateService {

    /** Delete reason in the engine history of a run the update killed. */
    static final String KILL_REASON = "killed by an engine update";
    /** Kill passes: a later pass catches a run whose next node registered while the previous one ran. */
    static final int KILL_PASSES = 3;
    /** Non-zero on purpose: systemd's {@code Restart=on-failure} does not relaunch a clean exit. */
    public static final int RELAUNCH_EXIT_CODE = 75;
    static final long MAX_UPDATE_BYTES = 1L * 1024 * 1024 * 1024; // 1 GiB
    static final String INSTALLED_VERSION_STATE_REL = "config/installed-version.state";
    static final Pattern ARTIFACT_PATH_PATTERN = Pattern.compile(
            "^(sqs|sqs-pro)/(linux|macos|darwin|windows)(/[A-Za-z0-9._-]+)?/[A-Za-z0-9._-]+\\.jar$");
    private static final Pattern SHA256_HEX_PATTERN = Pattern.compile("^[0-9a-fA-F]{64}$");
    private static final Pattern SHA512_HEX_PATTERN = Pattern.compile("^[0-9a-fA-F]{128}$");
    private static final int MAX_MANIFEST_BYTES = 1_048_576;
    private static final long HANDOVER_GRACE_MS = 3_000L;
    private static final Duration HTTP_TIMEOUT = Duration.ofMinutes(5);
    private static final String RELEASE_PREFIX = "/releases/client/";

    private final WorkIntakeGate intake;
    private final DispatchExecutionRegistry dispatchRegistry;
    private final RunTerminationService runTermination;
    private final ProcessEngine processEngine;
    private final ReleaseHttpClient releaseHttp;
    private final ObjectMapper objectMapper;
    private final ReleaseSignatureVerifier releaseSignatures;
    private final String backendBaseUrl;
    /** Injected true in production. Direct construction leaves the .sig.v2 fallback available. */
    @Value("${sqs.release.signing.require-v3:true}")
    private boolean requireReleaseV3;
    /** Blank uses the stamped build time. {@code true} refuses a manifest with no expiresAt. */
    @Value("${sqs.update.require-expires-at:}")
    private String requireExpiresAt;
    private final DaemonLifecycleService lifecycle;
    private final ExecutorService worker = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "sqs-daemon-update");
        t.setDaemon(true);
        return t;
    });
    private final AtomicBoolean running = new AtomicBoolean(false);
    private volatile ExecutionHaltGuard executionHaltGuard;

    public DaemonUpdateService(
            WorkIntakeGate intake,
            DispatchExecutionRegistry dispatchRegistry,
            RunTerminationService runTermination,
            ProcessEngine processEngine,
            ReleaseHttpClient releaseHttp,
            ObjectMapper objectMapper,
            ReleaseSignatureVerifier releaseSignatures,
            DaemonLifecycleService lifecycle,
            @Value("${sqs.backend.base-url:}") String backendBaseUrl) {
        this.intake = intake;
        this.dispatchRegistry = dispatchRegistry;
        this.runTermination = runTermination;
        this.processEngine = processEngine;
        this.releaseHttp = releaseHttp;
        this.objectMapper = objectMapper;
        this.releaseSignatures = releaseSignatures;
        this.lifecycle = lifecycle;
        this.backendBaseUrl = backendBaseUrl == null ? "" : backendBaseUrl.trim();
    }

    @Autowired(required = false)
    public void setExecutionHaltGuard(ExecutionHaltGuard executionHaltGuard) {
        this.executionHaltGuard = executionHaltGuard;
    }

    /**
     * Publish the build identity. The launcher's {@code <jar>.update-pending} is NOT cleared here:
     * a process that merely started has not proven the update works — {@link UpdateProbation}
     * clears it on the first 2xx heartbeat and rolls back when that never comes.
     * The boot may also be the OLD jar after a rollback — {@link #reconcileUpdateAttempt}
     * runs once the jar hash lands and turns that into a visible FAILED instead of silence.
     */
    @EventListener(ApplicationReadyEvent.class)
    void onReady() {
        seedInstalledIdentity();
        try {
            Path jar = runningJar();
            Files.deleteIfExists(jar.resolveSibling(jar.getFileName() + ".new.part"));
            Files.deleteIfExists(UpdateDiskCheck.dataDir(jar).resolve(jar.getFileName() + ".new.part"));
        } catch (Exception ex) {
            log.warn("daemon-update: could not clear the partial download: {}", ex.toString());
        }
        DaemonBuild.computeJarSha256Async();
        reconcileUpdateAttempt();
    }

    /**
     * Reads the {@code <jar>.update-attempt} marker the previous process wrote just before handing
     * over, once the running jar's sha is known. Target == running: the update landed, nothing to
     * say. Anything else: the new build never came up and a launcher restored the previous jar —
     * without this, that failure was invisible everywhere (the FE kept showing "Update available"
     * as if nothing had happened).
     */
    private void reconcileUpdateAttempt() {
        Thread t = new Thread(() -> {
            try {
                Path jar = runningJar();
                Path sibling = jar.resolveSibling(jar.getFileName() + ".update-attempt");
                Path data = UpdateDiskCheck.dataDir(jar).resolve(jar.getFileName() + ".update-attempt");
                Path marker = Files.isRegularFile(sibling) ? sibling : data;
                if (!Files.isRegularFile(marker)) {
                    return;
                }
                String target = Files.readString(marker).trim();
                Files.deleteIfExists(sibling);
                Files.deleteIfExists(data);
                if (target.isEmpty()) {
                    return;
                }
                String running = DaemonBuild.awaitJarSha256(Duration.ofMinutes(2));
                String rollback = attemptRollbackMessage(target, running);
                if (rollback == null) {
                    if (running != null) {
                        log.info("daemon-update: updated build {} is running", abbrev(target));
                    }
                } else {
                    // UpdateProbation may already have reported the precise reason (no control-plane
                    // contact) for this very rollback — keep that instead of the generic message.
                    if (!DaemonBuild.hasFailure()) {
                        DaemonBuild.updateFailed(rollback);
                    }
                    log.warn("daemon-update: {} (running {})", rollback, abbrev(running));
                }
            } catch (Exception ex) {
                log.debug("daemon-update: attempt reconciliation skipped: {}", ex.toString());
            }
        }, "sqs-daemon-update-reconcile");
        t.setDaemon(true);
        t.start();
    }

    /** Runs an update would kill right now: those with a node in flight, Designer Runs included. */
    public int runningInstances() {
        return dispatchRegistry.processInstancesInFlight().size();
    }

    /**
     * Closes intake and schedules the swap. Returns immediately so the command
     * result can leave on the next heartbeat, before this process is stopped.
     */
    public String begin() {
        if (!running.compareAndSet(false, true)) {
            return "update already in progress";
        }
        intake.close(WorkIntakeGate.Reason.UPDATE);
        DaemonBuild.updateStarted();
        worker.execute(this::runUpdate);
        return "update accepted; new runs wait, running instances are killed once the release is verified, then the swap starts";
    }

    @PreDestroy
    void shutdown() {
        worker.shutdownNow();
    }

    private void runUpdate() {
        pauseJobAcquisition();
        Path staged = null;
        try {
            Path jar = runningJar();
            lifecycle.requireRelaunchable(jar);
            // Before anything downloads or is killed: on a full disk the new build cannot come up.
            String disk = UpdateDiskCheck.shortfall(jar, UpdateDiskCheck.dataDir(jar));
            if (disk != null) {
                throw new IllegalStateException(disk);
            }
            staged = isJarDirectoryWritable(jar)
                    ? jar.resolveSibling(jar.getFileName().toString() + ".new")
                    : UpdateDiskCheck.dataDir(jar).resolve(jar.getFileName() + ".new");
            String sha = downloadVerified(jar, staged);
            String current = sha256(jar);
            if (sha.equalsIgnoreCase(current)) {
                Files.deleteIfExists(staged);
                resumeJobAcquisition();
                intake.open(WorkIntakeGate.Reason.UPDATE);
                running.set(false);
                DaemonBuild.updateIdle();
                log.info("daemon-update: running jar already matches the published release");
                return;
            }
            killRunningInstances();
            writeUpdateAttempt(jar, sha);
            ServiceManager via = lifecycle.relaunch(jar, staged, HANDOVER_GRACE_MS, "update");
            log.info("daemon-update: verified release staged; this process exits and {} starts it again",
                    via.relaunchesOnExit() ? via : "the relaunch helper");
        } catch (Exception ex) {
            discardStaged(staged);
            deleteUpdateAttempt();
            resumeJobAcquisition();
            intake.open(WorkIntakeGate.Reason.UPDATE);
            running.set(false);
            DaemonBuild.updateFailed(describeFailure(ex));
            log.warn("daemon-update: aborted, intake reopened: {}", describeFailure(ex), ex);
        }
    }

    /**
     * The sha of the build this process is about to hand over to, written just before the relaunch.
     * The next boot compares it with the jar that actually came up: a mismatch means a launcher
     * restored the previous build — the only place that rollback can still be seen.
     */
    static boolean isJarDirectoryWritable(Path jar) {
        Path dir = jar.toAbsolutePath().getParent();
        return dir != null && Files.isWritable(dir) && (!Files.exists(jar) || Files.isWritable(jar));
    }

    private static void writeUpdateAttempt(Path jar, String targetSha) {
        try {
            Path marker = isJarDirectoryWritable(jar)
                    ? jar.resolveSibling(jar.getFileName() + ".update-attempt")
                    : UpdateDiskCheck.dataDir(jar).resolve(jar.getFileName() + ".update-attempt");
            if (marker.getParent() != null) {
                Files.createDirectories(marker.getParent());
            }
            Files.writeString(marker, targetSha);
        } catch (IOException ex) {
            // Best-effort: losing the marker loses the rollback report, never the update itself.
            log.warn("daemon-update: could not write the attempt marker: {}", ex.getMessage());
        }
    }

    /**
     * An aborted update leaves no attempt marker, or the next boot would misread it as a rollback.
     * Best-effort like {@link #writeUpdateAttempt}: the running jar is re-resolved and simply
     * skipped when even that fails (the marker then matches nothing the next boot checks for
     * unless an attempt was really written — and then it was written by this same path).
     */
    private static void deleteUpdateAttempt() {
        try {
            Path jar = runningJar();
            Files.deleteIfExists(jar.resolveSibling(jar.getFileName() + ".update-attempt"));
            Files.deleteIfExists(UpdateDiskCheck.dataDir(jar).resolve(jar.getFileName() + ".update-attempt"));
        } catch (Exception ex) {
            log.debug("daemon-update: could not remove the attempt marker: {}", ex.toString());
        }
    }

    /** A failed update leaves no staged jar behind for the next launcher start to swap in. */
    private static void discardStaged(Path staged) {
        if (staged == null) {
            return;
        }
        try {
            Files.deleteIfExists(staged);
        } catch (IOException ex) {
            log.warn("daemon-update: could not remove the staged jar {}: {}", staged, ex.toString());
        }
    }

    private static String describeFailure(Throwable ex) {
        Throwable t = ex;
        while (t != null) {
            if (t.getMessage() != null && !t.getMessage().isBlank()) {
                return t.getClass().getSimpleName() + ": " + t.getMessage();
            }
            t = t.getCause();
        }
        return ex.toString();
    }

    private void pauseJobAcquisition() {
        AsyncExecutor executor = asyncExecutor();
        if (executor != null && executor.isActive()) {
            // Stops taking new timer starts and async jobs. Jobs already running finish.
            // Due timers stay in the database and fire after the new process boots.
            executor.shutdown();
        }
    }

    void resumeJobAcquisition() {
        ExecutionHaltGuard guard = this.executionHaltGuard;
        if (guard != null) {
            guard.resumeIfActive();
            return;
        }
        AsyncExecutor executor = asyncExecutor();
        if (executor != null && !executor.isActive()) {
            executor.start();
        }
    }

    private AsyncExecutor asyncExecutor() {
        if (processEngine.getProcessEngineConfiguration() instanceof ProcessEngineConfigurationImpl cfg) {
            return cfg.getAsyncExecutor();
        }
        return null;
    }

    /**
     * Kills every run that still has a node in flight, Designer Runs included, through the same
     * path as the control plane's {@code cancel-instance}: containers reaped, the run deleted and
     * reported CANCELED, history kept. Its wait-states are discarded so the next boot does not
     * hydrate them. A kill that fails is logged and skipped — the swap still goes ahead, and that
     * run's wait-state is discarded as an orphan on the next boot. Never retries one run twice.
     */
    void killRunningInstances() {
        Set<String> attempted = new HashSet<>();
        int killed = 0;
        for (int pass = 0; pass < KILL_PASSES; pass++) {
            Set<String> running = dispatchRegistry.processInstancesInFlight();
            running.removeAll(attempted);
            if (running.isEmpty()) {
                break;
            }
            // Operator-facing: the FE shows this under "Updating…" instead of a bare spinner.
            DaemonBuild.updateDetail("stopping " + running.size() + " running instance(s)");
            for (String processInstanceId : running) {
                attempted.add(processInstanceId);
                try {
                    if (runTermination.terminate(processInstanceId, KILL_REASON).terminated()) {
                        killed++;
                    }
                    dispatchRegistry.discardRun(processInstanceId, KILL_REASON);
                } catch (RuntimeException ex) {
                    log.warn("daemon-update: could not kill instance {}: {}", processInstanceId, ex.toString());
                }
            }
        }
        DaemonBuild.updateDetail(null);
        if (killed > 0) {
            log.info("daemon-update: killed {} running instance(s) before the swap", killed);
        }
    }

    private String downloadVerified(Path jar, Path staged) throws Exception {
        if (backendBaseUrl.isBlank()) {
            throw new IllegalStateException("sqs.backend.base-url is empty");
        }
        String os = osToken();
        String product = jar.getFileName().toString().contains("sqs-pro") ? "sqs-pro" : "sqs";
        String manifestUrl = backendBaseUrl.replaceAll("/+$", "") + RELEASE_PREFIX + "release-manifest.json";
        HttpRequest req = releaseHttp.get(URI.create(manifestUrl), HTTP_TIMEOUT).build();
        HttpResponse<byte[]> manifestResp =
                releaseHttp.client().send(req, HttpResponse.BodyHandlers.ofByteArray());
        if (manifestResp.statusCode() != 200) {
            throw new IOException("manifest HTTP " + manifestResp.statusCode());
        }
        byte[] manifestBody = manifestResp.body();
        if (manifestBody == null || manifestBody.length == 0 || manifestBody.length > MAX_MANIFEST_BYTES) {
            throw new IOException("manifest is empty or exceeds size cap");
        }
        verifyManifestSignature(manifestUrl, manifestBody);
        JsonNode root = objectMapper.readTree(manifestBody);
        JsonNode artifacts = root.path("artifacts");
        JsonNode match = null;
        for (JsonNode artifact : artifacts) {
            if (!"bootjar".equals(artifact.path("kind").asText())) {
                continue;
            }
            if (!os.equals(artifact.path("os").asText())) {
                continue;
            }
            String path = artifact.path("path").asText("");
            if (path.startsWith(product + "/")) {
                match = artifact;
                break;
            }
        }
        if (match == null) {
            throw new IllegalStateException("no " + product + " " + os + " bootjar in the release manifest");
        }
        Path stateFile = UpdateDiskCheck.dataDir(jar).resolve(INSTALLED_VERSION_STATE_REL);
        verifyManifestFreshnessAndAntiRollback(root, match, stateFile, ReleaseIdentity.load(),
                parsedRequireExpiresAt());

        String sha = match.path("sha256").asText("").trim();
        String sha512 = match.path("sha512").asText("").trim();
        String path = match.path("path").asText("").trim();
        if (sha.isBlank() || path.isBlank()) {
            throw new IllegalStateException("release artifact is missing sha256 or path");
        }
        if (!SHA256_HEX_PATTERN.matcher(sha).matches()) {
            throw new IllegalStateException("release artifact has malformed sha256");
        }
        if (!sha512.isBlank() && !SHA512_HEX_PATTERN.matcher(sha512).matches()) {
            throw new IllegalStateException("release artifact has malformed sha512");
        }
        if (!isValidArtifactPath(product, path)) {
            throw new SecurityException("release artifact path failed validation: " + path);
        }
        long manifestSize = match.path("size").asLong(-1L);
        if (manifestSize > MAX_UPDATE_BYTES) {
            throw new IOException("release artifact exceeds 1 GiB limit (" + manifestSize + " bytes)");
        }
        long byteCap = manifestSize > 0
                ? Math.min(manifestSize + 1024L, MAX_UPDATE_BYTES)
                : MAX_UPDATE_BYTES;

        String jarUrl = backendBaseUrl.replaceAll("/+$", "") + RELEASE_PREFIX + path;
        HttpRequest jarReq = releaseHttp.get(URI.create(jarUrl), HTTP_TIMEOUT).build();
        // Only a verified jar may ever sit at <jar>.new — the launcher swaps whatever is there.
        Path part = staged.resolveSibling(staged.getFileName() + ".part");
        boolean moved = false;
        try {
            HttpResponse<InputStream> jarResp =
                    releaseHttp.client().send(jarReq, HttpResponse.BodyHandlers.ofInputStream());
            if (jarResp.statusCode() != 200) {
                try (InputStream ignored = jarResp.body()) {
                    // close stream
                }
                throw new IOException("bootjar HTTP " + jarResp.statusCode());
            }
            String got = streamBoundedWithSha256(jarResp.body(), part, byteCap);
            if (!sha.equalsIgnoreCase(got)) {
                throw new IOException("bootjar sha256 mismatch");
            }
            if (!sha512.isBlank() && !sha512.equalsIgnoreCase(sha512Hex(part))) {
                throw new IOException("bootjar sha512 mismatch");
            }
            try {
                Files.move(part, staged, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException ignored) {
                Files.move(part, staged, StandardCopyOption.REPLACE_EXISTING);
            }
            moved = true;
        } finally {
            if (!moved) {
                try {
                    Files.deleteIfExists(part);
                } catch (IOException ignored) {
                }
            }
        }
        recordVersionState(stateFile, root, match);
        return sha;
    }

    static boolean isValidArtifactPath(String product, String path) {
        if (product == null || path == null || path.isBlank() || !path.startsWith(product + "/")) {
            return false;
        }
        if (path.contains("..") || path.indexOf('\\') >= 0 || path.indexOf('?') >= 0
                || path.indexOf('#') >= 0 || path.indexOf(':') >= 0) {
            return false;
        }
        for (int i = 0; i < path.length(); i++) {
            char c = path.charAt(i);
            if (c <= 0x1F || c == 0x7F) {
                return false;
            }
        }
        if (!ARTIFACT_PATH_PATTERN.matcher(path).matches()) {
            return false;
        }
        for (String seg : path.split("/")) {
            if (seg.isEmpty() || ".".equals(seg) || "..".equals(seg)) {
                return false;
            }
        }
        return true;
    }

    static String streamBoundedWithSha256(InputStream in, Path dest, long maxBytes) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        Files.createDirectories(dest.toAbsolutePath().getParent());
        long total = 0L;
        byte[] buf = new byte[64 * 1024];
        try (InputStream src = in;
             OutputStream out = Files.newOutputStream(
                     dest, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            int n;
            while ((n = src.read(buf)) != -1) {
                total += n;
                if (total > maxBytes) {
                    throw new IOException("download exceeded maximum allowed size (" + maxBytes + " bytes)");
                }
                digest.update(buf, 0, n);
                out.write(buf, 0, n);
            }
            out.flush();
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    record VersionState(String version, String builtAt, String channel) {
        VersionState(String version, String builtAt) {
            this(version, builtAt, null);
        }
    }

    /** Refuse a release older than the installed build unless the manifest sets allowRollback. */
    static void verifyManifestFreshnessAndAntiRollback(JsonNode root, JsonNode artifact, Path stateFile) {
        verifyManifestFreshnessAndAntiRollback(root, artifact, stateFile, ReleaseIdentity.load(), null);
    }

    static void verifyManifestFreshnessAndAntiRollback(JsonNode root, JsonNode artifact, Path stateFile,
                                                       VersionState embedded) {
        verifyManifestFreshnessAndAntiRollback(root, artifact, stateFile, embedded, null);
    }

    static void verifyManifestFreshnessAndAntiRollback(JsonNode root, JsonNode artifact, Path stateFile,
                                                       VersionState embedded, Boolean requireExpiresAt) {
        String expiresAt = firstNonBlankText(artifact, root, "expiresAt");
        if (expiresAt == null) {
            if (expiresAtRequired(requireExpiresAt, embedded)) {
                throw new SecurityException("release manifest is missing expiresAt");
            }
        } else {
            Instant exp;
            try {
                exp = Instant.parse(expiresAt);
            } catch (Exception ex) {
                throw new IllegalStateException("release manifest has invalid expiresAt: " + expiresAt, ex);
            }
            if (Instant.now().isAfter(exp)) {
                throw new SecurityException("release manifest expired at " + exp);
            }
        }
        boolean allowRollback = boolField(root, "allowRollback") || boolField(artifact, "allowRollback");
        if (allowRollback) {
            return;
        }
        String candidateVersion = firstNonBlankText(artifact, root, "version");
        String candidateBuiltAt = firstNonBlankText(artifact, root, "builtAt");
        String candidateChannel = firstNonBlankText(artifact, root, "channel");
        VersionState installed = releaseFloor(readVersionState(stateFile), embedded);
        boolean versionsComparable = installed != null && installed.version() != null && candidateVersion != null;
        if (versionsComparable) {
            int cmp = compareSemver(candidateVersion, installed.version());
            if (cmp < 0) {
                throw new SecurityException("refusing version downgrade from "
                        + installed.version() + " to " + candidateVersion);
            }
            if (cmp == 0) {
                refuseOlderBuiltAt(candidateBuiltAt, installed.builtAt(), candidateVersion);
            }
            return;
        }
        if (installed == null || installed.builtAt() == null || candidateBuiltAt == null) {
            return;
        }
        if (channelChanged(installed.channel(), candidateChannel)) {
            return;
        }
        refuseOlderBuiltAt(candidateBuiltAt, installed.builtAt(), null);
    }

    /** Blank configuration follows the identity stamped into this build. */
    static boolean expiresAtRequired(Boolean configured, VersionState identity) {
        if (configured != null) {
            return configured;
        }
        if (identity == null || identity.builtAt() == null) {
            return false;
        }
        try {
            return Instant.parse(identity.builtAt()).isAfter(Instant.parse("2026-12-13T00:00:00Z"));
        } catch (Exception ex) {
            return false;
        }
    }

    private Boolean parsedRequireExpiresAt() {
        if (requireExpiresAt == null || requireExpiresAt.isBlank()) {
            return null;
        }
        return Boolean.parseBoolean(requireExpiresAt.trim());
    }

    private static boolean channelChanged(String installed, String candidate) {
        return installed != null && candidate != null && !installed.equals(candidate);
    }

    private static void refuseOlderBuiltAt(String candidateBuiltAt, String installedBuiltAt, String version) {
        if (candidateBuiltAt == null || installedBuiltAt == null) {
            return;
        }
        try {
            if (Instant.parse(candidateBuiltAt).isBefore(Instant.parse(installedBuiltAt))) {
                String label = version == null ? "" : " for version " + version;
                throw new SecurityException("refusing older build timestamp" + label
                        + " (" + candidateBuiltAt + " < " + installedBuiltAt + ")");
            }
        } catch (SecurityException se) {
            throw se;
        } catch (Exception ignored) {
            // Non-ISO informational build label — semver equality already verified.
        }
    }

    /** The higher of the marker and the identity stamped into this build. A null side is ignored. */
    static VersionState releaseFloor(VersionState marker, VersionState embedded) {
        if (marker == null) {
            return embedded;
        }
        if (embedded == null) {
            return marker;
        }
        if (marker.version() == null || embedded.version() == null) {
            String version = marker.version() != null ? marker.version() : embedded.version();
            String builtAt = laterBuiltAt(marker.builtAt(), embedded.builtAt());
            String channel = marker.channel() != null ? marker.channel() : embedded.channel();
            if (version == null && builtAt == null) {
                return null;
            }
            return new VersionState(version, builtAt, channel);
        }
        int cmp = compareSemver(marker.version(), embedded.version());
        boolean markerNewer = cmp > 0 || (cmp == 0 && !instantBefore(marker.builtAt(), embedded.builtAt()));
        VersionState primary = markerNewer ? marker : embedded;
        VersionState secondary = markerNewer ? embedded : marker;
        String builtAt = primary.builtAt() != null ? primary.builtAt() : secondary.builtAt();
        String channel = primary.channel() != null ? primary.channel() : secondary.channel();
        return new VersionState(primary.version(), builtAt, channel);
    }

    private static String laterBuiltAt(String a, String b) {
        if (a == null) {
            return b;
        }
        if (b == null) {
            return a;
        }
        try {
            return Instant.parse(a).isBefore(Instant.parse(b)) ? b : a;
        } catch (Exception ex) {
            return a;
        }
    }

    private static boolean instantBefore(String earlier, String later) {
        if (earlier == null || later == null) {
            return false;
        }
        try {
            return Instant.parse(earlier).isBefore(Instant.parse(later));
        } catch (Exception ex) {
            return false;
        }
    }

    private void seedInstalledIdentity() {
        try {
            Path stateFile = UpdateDiskCheck.dataDir(runningJar()).resolve(INSTALLED_VERSION_STATE_REL);
            seedInstalledMarker(stateFile, ReleaseIdentity.load());
        } catch (Exception ex) {
            log.warn("daemon-update: could not seed the installed version: {}", ex.toString());
        }
    }

    /** Writes the running build onto disk when no marker exists yet. */
    static boolean seedInstalledMarker(Path stateFile, VersionState embedded) {
        if (stateFile == null || embedded == null || embedded.version() == null || embedded.builtAt() == null) {
            return false;
        }
        if (readVersionState(stateFile) != null) {
            return false;
        }
        recordVersionState(stateFile, embedded);
        return readVersionState(stateFile) != null;
    }

    static VersionState readVersionState(Path stateFile) {
        if (stateFile == null || !Files.isRegularFile(stateFile, LinkOption.NOFOLLOW_LINKS)) {
            return null;
        }
        try {
            Properties p = new Properties();
            p.load(new ByteArrayInputStream(Files.readAllBytes(stateFile)));
            String ver = trimToNull(p.getProperty("version"));
            String builtAt = trimToNull(p.getProperty("builtAt"));
            String channel = trimToNull(p.getProperty("channel"));
            if (ver == null && builtAt == null) {
                return null;
            }
            return new VersionState(ver, builtAt, channel);
        } catch (Exception ex) {
            log.warn("daemon-update: could not read {}: {}", stateFile, ex.getMessage());
            return null;
        }
    }

    static void recordVersionState(Path stateFile, JsonNode root, JsonNode artifact) {
        if (stateFile == null) {
            return;
        }
        String candidateVersion = firstNonBlankText(artifact, root, "version");
        if (candidateVersion == null) {
            return;
        }
        recordVersionState(stateFile, new VersionState(
                candidateVersion,
                firstNonBlankText(artifact, root, "builtAt"),
                firstNonBlankText(artifact, root, "channel")));
    }

    static void recordVersionState(Path stateFile, VersionState state) {
        if (stateFile == null || state == null || state.version() == null) {
            return;
        }
        try {
            Properties p = new Properties();
            p.setProperty("version", state.version());
            if (state.builtAt() != null) {
                p.setProperty("builtAt", state.builtAt());
            }
            if (state.channel() != null) {
                p.setProperty("channel", state.channel());
            }
            p.setProperty("updatedAt", Instant.now().toString());
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            p.store(baos, "sqs highest installed version (anti-rollback)");
            OwnerOnlyFiles.writeAtomic(stateFile, baos.toByteArray());
        } catch (Exception ex) {
            log.warn("daemon-update: could not persist {}: {}", stateFile, ex.getMessage());
        }
    }

    /** Compares two SemVer 2.0.0 version strings (ignoring optional {@code v} prefix and {@code +build}). */
    public static int compareSemver(String a, String b) {
        String cleanA = stripBuildMeta(stripLeadingV(a));
        String cleanB = stripBuildMeta(stripLeadingV(b));
        int dashA = cleanA.indexOf('-');
        int dashB = cleanB.indexOf('-');
        String coreA = dashA >= 0 ? cleanA.substring(0, dashA) : cleanA;
        String coreB = dashB >= 0 ? cleanB.substring(0, dashB) : cleanB;
        String preA = dashA >= 0 ? cleanA.substring(dashA + 1) : null;
        String preB = dashB >= 0 ? cleanB.substring(dashB + 1) : null;

        String[] partsA = coreA.split("\\.");
        String[] partsB = coreB.split("\\.");
        int max = Math.max(partsA.length, partsB.length);
        for (int i = 0; i < max; i++) {
            long numA = i < partsA.length ? parseSegmentLong(partsA[i]) : 0L;
            long numB = i < partsB.length ? parseSegmentLong(partsB[i]) : 0L;
            if (numA >= 0 && numB >= 0) {
                int c = Long.compare(numA, numB);
                if (c != 0) {
                    return c;
                }
            } else {
                String sA = i < partsA.length ? partsA[i] : "0";
                String sB = i < partsB.length ? partsB[i] : "0";
                int c = sA.compareTo(sB);
                if (c != 0) {
                    return c;
                }
            }
        }
        if (preA == null && preB == null) {
            return 0;
        }
        if (preA == null) {
            return 1; // release > pre-release
        }
        if (preB == null) {
            return -1;
        }
        String[] prePartsA = preA.split("\\.");
        String[] prePartsB = preB.split("\\.");
        int minPre = Math.min(prePartsA.length, prePartsB.length);
        for (int i = 0; i < minPre; i++) {
            long numA = parseSegmentLong(prePartsA[i]);
            long numB = parseSegmentLong(prePartsB[i]);
            int c;
            if (numA >= 0 && numB >= 0) {
                c = Long.compare(numA, numB);
            } else if (numA >= 0) {
                c = -1; // numeric identifiers have lower precedence than non-numeric in SemVer 2.0
            } else if (numB >= 0) {
                c = 1;
            } else {
                c = prePartsA[i].compareTo(prePartsB[i]);
            }
            if (c != 0) {
                return c;
            }
        }
        return Integer.compare(prePartsA.length, prePartsB.length);
    }

    private static String stripLeadingV(String v) {
        String t = v == null ? "" : v.trim();
        return (t.startsWith("v") || t.startsWith("V")) && t.length() > 1 ? t.substring(1) : t;
    }

    private static String stripBuildMeta(String v) {
        int plus = v.indexOf('+');
        return plus >= 0 ? v.substring(0, plus) : v;
    }

    private static long parseSegmentLong(String seg) {
        if (seg == null || seg.isEmpty()) {
            return 0L;
        }
        for (int i = 0; i < seg.length(); i++) {
            if (!Character.isDigit(seg.charAt(i))) {
                return -1L;
            }
        }
        try {
            return Long.parseLong(seg);
        } catch (NumberFormatException ex) {
            return -1L;
        }
    }

    private static String firstNonBlankText(JsonNode primary, JsonNode fallback, String field) {
        String a = textField(primary, field);
        return a != null ? a : textField(fallback, field);
    }

    private static String textField(JsonNode node, String field) {
        if (node == null || !node.isObject()) {
            return null;
        }
        JsonNode v = node.get(field);
        return v != null && v.isTextual() ? trimToNull(v.asText()) : null;
    }

    private static boolean boolField(JsonNode node, String field) {
        return node != null && node.isObject() && node.path(field).asBoolean(false);
    }

    private static String trimToNull(String s) {
        if (s == null) {
            return null;
        }
        String t = s.trim();
        return t.isEmpty() ? null : t;
    }

    /**
     * Fetches {@code .sig.v3} first. A missing v3 file falls back to {@code .sig.v2}
     * only when {@code sqs.release.signing.require-v3} is false.
     */
    private void verifyManifestSignature(String manifestUrl, byte[] manifestBody) throws Exception {
        byte[] v3 = signatureAt(manifestUrl + ".sig.v3", 262144);
        byte[] v2 = v3 == null ? signatureAt(manifestUrl + ".sig.v2", 4096) : null;
        releaseSignatures.verifyBest("client release manifest", manifestBody, v3, v2, requireReleaseV3);
    }

    /** {@code null} when the origin answers 404. The legacy {@code .sig} file is never requested. */
    private byte[] signatureAt(String url, int maxBytes) throws Exception {
        HttpRequest req = releaseHttp.get(URI.create(url), HTTP_TIMEOUT).build();
        HttpResponse<byte[]> resp =
                releaseHttp.client().send(req, HttpResponse.BodyHandlers.ofByteArray());
        if (resp.statusCode() == 404) {
            return null;
        }
        if (resp.statusCode() != 200) {
            throw new IOException("manifest signature HTTP " + resp.statusCode());
        }
        byte[] body = resp.body();
        if (body == null || body.length == 0 || body.length > maxBytes) {
            throw new IOException("manifest signature is missing or oversized");
        }
        return body;
    }

    private static String sha512Hex(Path file) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-512");
        try (InputStream in = Files.newInputStream(file)) {
            byte[] buf = new byte[64 * 1024];
            int n;
            while ((n = in.read(buf)) >= 0) {
                if (n > 0) {
                    digest.update(buf, 0, n);
                }
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    public static Path runningJar() {
        String loc = DaemonUpdateService.class.getProtectionDomain().getCodeSource().getLocation().toString();
        return jarPathFrom(loc, System.getProperty("java.class.path", ""));
    }

    /**
     * The boot jar on disk. Classes load from inside it, so the code source reads
     * {@code jar:nested:/…/sqs.jar/!BOOT-INF/classes/!/}; resolving that as-is gave a read-only
     * nested-jar path, and every update died writing the download beside it.
     */
    static Path jarPathFrom(String codeSource, String classPath) {
        String loc = codeSource;
        if (loc.startsWith("jar:")) {
            loc = loc.substring(4);
        }
        int bang = loc.indexOf('!');
        if (bang > 0) {
            loc = loc.substring(0, bang);
        }
        if (loc.startsWith("nested:")) {
            loc = "file:" + loc.substring("nested:".length());
        }
        while (loc.endsWith("/")) {
            loc = loc.substring(0, loc.length() - 1);
        }
        if (loc.startsWith("file:") && loc.endsWith(".jar")) {
            return Path.of(URI.create(loc));
        }
        String first = classPath.split(java.io.File.pathSeparator, 2)[0];
        if (first.endsWith(".jar")) {
            return Path.of(first).toAbsolutePath();
        }
        throw new IllegalStateException("daemon is not running from a boot jar: " + codeSource);
    }

    /**
     * {@code null} when the recorded attempt landed (target == running) or cannot be judged;
     * otherwise the operator-facing rollback message. A mismatch can only mean a launcher
     * restored the previous jar after the new one failed to come up.
     */
    static String attemptRollbackMessage(String targetSha, String runningSha) {
        if (targetSha == null || targetSha.isBlank() || runningSha == null || runningSha.isBlank()) {
            return null;
        }
        return targetSha.equalsIgnoreCase(runningSha) ? null
                : "the update to build " + abbrev(targetSha) + " did not come up; the previous build was restored";
    }

    private static String abbrev(String sha) {
        return sha == null ? "?" : sha.substring(0, Math.min(12, sha.length()));
    }

    private static String osToken() {
        String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        if (os.contains("win")) {
            return "windows";
        }
        if (os.contains("mac")) {
            return "darwin";
        }
        return "linux";
    }

    static String sha256(Path file) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        try (InputStream in = Files.newInputStream(file)) {
            byte[] buf = new byte[8192];
            int n;
            while ((n = in.read(buf)) > 0) {
                digest.update(buf, 0, n);
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }
}
