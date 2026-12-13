package com.studioquack.sqs.sandbox.oci;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.sandbox.egress.EgressReadiness;
import com.studioquack.sqs.sandbox.egress.SandboxEgressManager;
import com.studioquack.sqs.sandbox.egress.SandboxNetworkGuard;
import com.studioquack.sqs.sandbox.stateful.OciCli;
import com.studioquack.sqs.sandbox.stateful.OciImageBuildProgressReporter;
import com.studioquack.sqs.sandbox.stateful.OciImageDigestReporter;
import com.studioquack.sqs.sandbox.stateful.StatefulInstanceManager;
import com.studioquack.sqs.sandbox.warmpool.WarmPool;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Lazy;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Async {@code podman build} for staged OCI contexts. Acknowledge is owned by {@code
 * BuildOciImageCommandHandler}; this service only runs the build on a bounded daemon executor,
 * streams log chunks, reports terminal digest status, and always deletes the staged context.
 */
@Slf4j
@Component
public class OciImageBuildService {

    /** Build-container memory cap (explicit in argv). */
    public static final String BUILD_MEMORY = "2048m";
    /**
     * Build-container CPU cap as CFS period/quota. {@code podman build} does not accept {@code --cpus}
     * (that flag is {@code podman run} only); 2 vCPU ≡ period 100000µs + quota 200000µs.
     */
    public static final String BUILD_CPU_PERIOD = "100000";
    public static final String BUILD_CPU_QUOTA = "200000";
    /** 4 GiB file-size ulimit — disk ceiling for build containers. */
    public static final String BUILD_FSIZE_ULIMIT = "fsize=4294967296:4294967296";
    /** Process-count ulimit for build steps (podman build does not accept --pids-limit). */
    public static final String BUILD_NPROC_ULIMIT = "nproc=1024:1024";
    /** Minimal file and UID capabilities needed by package managers after --cap-drop=ALL. */
    static final List<String> BUILD_CAP_ADD = List.of(
            "CAP_CHOWN",
            "CAP_DAC_OVERRIDE",
            "CAP_FOWNER",
            "CAP_FSETID",
            "CAP_KILL",
            "CAP_SETGID",
            "CAP_SETUID",
            "CAP_SETPCAP",
            "CAP_SETFCAP",
            "CAP_SYS_CHROOT");
    /** Default wall-clock for a local image build (20 min). */
    public static final int DEFAULT_WALL_CLOCK_SECONDS = 1200;
    /** Bound for FAILED {@code error} strings posted to the digest callback. */
    public static final int MAX_ERROR_CHARS = 2048;
    /** Cap on {@link SyncBuildResult#log} — further streamer chunks are dropped. */
    public static final int MAX_SYNC_LOG_CHARS = 65_536;

    private static final Duration INSPECT_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration RMI_TIMEOUT = Duration.ofSeconds(30);
    private static final AtomicInteger THREAD_SEQ = new AtomicInteger();
    private static final AtomicInteger SYNC_THREAD_SEQ = new AtomicInteger();
    /** Same Jackson seam {@link ImageInspection} uses for podman {@code {{json …}}} arrays. */
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final TypeReference<List<String>> STRING_LIST = new TypeReference<>() { };

    private final OciCli cli;
    private final OciBuildContextStore contextStore;
    private final OciImageBuildProgressReporter progress;
    private final OciImageDigestReporter digestReporter;
    private final ExecutorService executor;
    /** Dedicated internal executor for {@link #buildSync} so user builds never starve platform image builds. */
    private final ExecutorService syncExecutor;
    private final BuildStreamer streamer;
    private final SandboxEgressManager egressManager;
    /** Daemon-owned DNS pins for the build argv (validated once at wiring time). */
    private final List<String> dnsServers;
    /** Bounce a live user instance onto a rebuilt image. Null in unit tests. */
    private final StatefulInstanceManager statefulInstances;
    /** Cool idle warm-pool slots for a rebuilt image. Null in unit tests. */
    private final WarmPool warmPool;
    /**
     * Trusted probe cache for whether the container runtime delegates both {@code memory} and
     * {@code cpu} cgroup controllers to build containers. Never populated from untrusted build logs.
     */
    private volatile Boolean trustedBuildCapsCache;
    private final AtomicBoolean degradedBuildCapsLogged = new AtomicBoolean(false);

    @Autowired
    public OciImageBuildService(OciCli cli,
                                 OciBuildContextStore contextStore,
                                 OciImageBuildProgressReporter progress,
                                 OciImageDigestReporter digestReporter,
                                 SandboxEgressManager egressManager,
                                 org.springframework.core.env.Environment environment,
                                 @Autowired(required = false) @Lazy StatefulInstanceManager statefulInstances,
                                 @Autowired(required = false) WarmPool warmPool) {
        this(cli, contextStore, progress, digestReporter, defaultExecutor(), defaultSyncExecutor(),
                OciBuildLogStreamer::runStreaming, egressManager,
                // Builds legitimately resolve PUBLIC hosts (dependency fetch); pinning --dns keeps that working
                // while cutting the bridge-gateway path into the host's internal DNS (blank → the public default
                // set).
                com.studioquack.sqs.sandbox.egress.SandboxDns.parse(
                        environment == null ? "" : environment.getProperty(
                                com.studioquack.sqs.sandbox.egress.SandboxDns.CONFIG_KEY,
                                com.studioquack.sqs.sandbox.egress.SandboxDns.DEFAULT_SERVERS)),
                statefulInstances, warmPool);
    }

    /**
     * Test constructor: inject a custom executor and streamer for deterministic unit tests (no real
     * {@code podman build}). Null {@code egressManager} skips the gate.
     */
    public OciImageBuildService(OciCli cli,
                                 OciBuildContextStore contextStore,
                                 OciImageBuildProgressReporter progress,
                                 OciImageDigestReporter digestReporter,
                                 ExecutorService executor,
                                 BuildStreamer streamer) {
        this(cli, contextStore, progress, digestReporter, executor, streamer, null);
    }

    public OciImageBuildService(OciCli cli,
                                 OciBuildContextStore contextStore,
                                 OciImageBuildProgressReporter progress,
                                 OciImageDigestReporter digestReporter,
                                 ExecutorService executor,
                                 BuildStreamer streamer,
                                 SandboxEgressManager egressManager) {
        this(cli, contextStore, progress, digestReporter, executor, streamer, egressManager, null);
    }

    public OciImageBuildService(OciCli cli,
                                 OciBuildContextStore contextStore,
                                 OciImageBuildProgressReporter progress,
                                 OciImageDigestReporter digestReporter,
                                 ExecutorService executor,
                                 BuildStreamer streamer,
                                 SandboxEgressManager egressManager,
                                 List<String> dnsServers) {
        this(cli, contextStore, progress, digestReporter, executor, streamer, egressManager,
                dnsServers, null, null);
    }

    public OciImageBuildService(OciCli cli,
                                 OciBuildContextStore contextStore,
                                 OciImageBuildProgressReporter progress,
                                 OciImageDigestReporter digestReporter,
                                 ExecutorService executor,
                                 BuildStreamer streamer,
                                 SandboxEgressManager egressManager,
                                 List<String> dnsServers,
                                 StatefulInstanceManager statefulInstances,
                                 WarmPool warmPool) {
        this(cli, contextStore, progress, digestReporter, executor, executor, streamer, egressManager,
                dnsServers, statefulInstances, warmPool);
    }

    /** Package-visible constructor wiring separate async user-build and sync internal-build executors. */
    OciImageBuildService(OciCli cli,
                         OciBuildContextStore contextStore,
                         OciImageBuildProgressReporter progress,
                         OciImageDigestReporter digestReporter,
                         ExecutorService executor,
                         ExecutorService syncExecutor,
                         BuildStreamer streamer,
                         SandboxEgressManager egressManager,
                         List<String> dnsServers,
                         StatefulInstanceManager statefulInstances,
                         WarmPool warmPool) {
        this.cli = cli;
        this.contextStore = contextStore;
        this.progress = progress;
        this.digestReporter = digestReporter;
        this.executor = executor;
        this.syncExecutor = syncExecutor == null ? executor : syncExecutor;
        this.streamer = streamer;
        this.egressManager = egressManager;
        this.dnsServers = com.studioquack.sqs.sandbox.egress.SandboxDns.validate(dnsServers);
        this.statefulInstances = statefulInstances;
        this.warmPool = warmPool;
    }

    /** Submit async build. Returns immediately. */
    public void submit(BuildRequest req) {
        if (req == null) {
            return;
        }
        try {
            executor.execute(() -> runBuild(req));
        } catch (RejectedExecutionException reject) {
            log.warn("oci-build rejected (executor full) buildId={} ref={}",
                    req.buildId(), req.ref());
            reportFailed(req.envId(), req.buildId(), req.ref(), "build executor saturated");
            contextStore.deleteContext(req.buildId());
        }
    }

    public record BuildRequest(String envId, String buildId, String ref, String displayName,
                               int wallClockSeconds) {
    }

    /**
     * Terminal result of {@link #buildSync}. {@code error} is empty on success; {@code log} is
     * the concatenated streamer chunks (capped at {@link #MAX_SYNC_LOG_CHARS}).
     */
    public record SyncBuildResult(boolean success, String log, String error) {
    }

    /**
     * Synchronous test/platform image build. Reuses {@link #buildArgv}, the egress gate and {@code
     * SandboxNetworkEnsure} for {@code sqs-build}, and runs on {@link #syncExecutor} so user builds
     * cannot starve {@code BuiltinNodeLibraryManager}.
     */
    public SyncBuildResult buildSync(String envId, String buildId, String ref, int wallClockSeconds) {
        return buildSync(envId, buildId, ref, wallClockSeconds, false);
    }

    /** An engine recipe pulls a base the allow-list omits. */
    public SyncBuildResult buildSync(String envId, String buildId, String ref, int wallClockSeconds,
                                      boolean engineRecipe) {
        String safeRef = HardeningArgs.requireSafeImageRef(ref);
        log.debug("oci-build-sync envId={} buildId={} ref={}", envId, buildId, safeRef);
        if (!contextStore.contextExists(buildId)) {
            return new SyncBuildResult(false, "", "build context missing");
        }
        if (!cli.available() || cli.cliPath() == null || cli.cliPath().isBlank()) {
            return new SyncBuildResult(false, "", "OCI runtime unavailable");
        }
        // Same refuse-while-UNAVAILABLE gate as runBuild; do not start the streamer.
        if (egressManager != null) {
            EgressReadiness readiness = egressManager.readiness();
            if (!readiness.internetAllowed()) {
                return new SyncBuildResult(false, "",
                        readiness.refusalMessage());
            }
        }
        int wallSecs = wallClockSeconds > 0 ? wallClockSeconds : DEFAULT_WALL_CLOCK_SECONDS;
        StringBuilder logBuf = new StringBuilder();
        AtomicReference<OciBuildLogStreamer.Outcome> outcomeRef = new AtomicReference<>();
        AtomicReference<String> errorRef = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);
        Future<?> future;
        try {
            future = syncExecutor.submit(() -> {
                try {
                    outcomeRef.set(streamBuild(buildId, safeRef, wallSecs,
                            chunk -> appendSyncLog(logBuf, chunk), engineRecipe));
                } catch (Exception ex) {
                    errorRef.set(message(ex));
                    log.warn("oci-build-sync exception envId={} buildId={} ref={}: {}",
                            envId, buildId, safeRef, ex.toString());
                } finally {
                    latch.countDown();
                }
            });
        } catch (RejectedExecutionException reject) {
            log.warn("oci-build-sync rejected (executor full) buildId={} ref={}",
                    buildId, safeRef);
            return new SyncBuildResult(false, "", "build executor saturated");
        }
        boolean finished;
        try {
            finished = latch.await(wallSecs, TimeUnit.SECONDS);
        } catch (InterruptedException ie) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            return new SyncBuildResult(false, snapshotSyncLog(logBuf), "build timed out");
        }
        if (!finished) {
            // Cancel the worker thread so OciBuildLogStreamer destroys the underlying podman build process.
            future.cancel(true);
            return new SyncBuildResult(false, snapshotSyncLog(logBuf), "build timed out");
        }
        if (errorRef.get() != null) {
            return new SyncBuildResult(false, snapshotSyncLog(logBuf), errorRef.get());
        }
        OciBuildLogStreamer.Outcome outcome = outcomeRef.get();
        if (outcome != null && outcome.exitCode() == 0 && !outcome.timedOut()) {
            log.info("oci-build-sync ok envId={} buildId={} ref={}", envId, buildId, safeRef);
            recycleAfterSuccessfulBuild(envId, safeRef);
            return new SyncBuildResult(true, snapshotSyncLog(logBuf), "");
        }
        String err = failureMessage(outcome);
        log.warn("oci-build-sync failed envId={} buildId={} ref={} err={}",
                envId, buildId, safeRef, err);
        return new SyncBuildResult(false, snapshotSyncLog(logBuf), err);
    }

    /** Package-visible for tests: build argv without running. Uses the default DNS pins. */
    static List<String> buildArgv(String cliPath, String ref, Path contextDir) {
        return buildArgv(cliPath, ref, contextDir,
                com.studioquack.sqs.sandbox.egress.SandboxDns.defaults());
    }

    /** Package-visible for tests: build argv without running, with explicit DNS pins. */
    static List<String> buildArgv(String cliPath, String ref, Path contextDir, List<String> dnsServers) {
        return buildArgv(cliPath, ref, contextDir, dnsServers, false);
    }

    /**
     * Package-visible for tests: build argv without running, with explicit DNS pins and
     * no-named-network flag. Both DEGRADED egress hosts and rootless builders omit {@code --network}
     * because rootless Buildah refuses named networks.
     */
    static List<String> buildArgv(String cliPath, String ref, Path contextDir, List<String> dnsServers,
                                  boolean omitNamedNetwork) {
        return buildArgv(cliPath, ref, contextDir, dnsServers, omitNamedNetwork, true);
    }

    /**
     * Package-visible for tests. {@code resourceCaps=false} drops the cgroup-backed
     * {@code --memory}/{@code --cpu-*} caps for a host that cannot apply them (see
     * {@link CgroupCaps}); the rlimit-backed {@code fsize} ulimit stays.
     */
    static List<String> buildArgv(String cliPath, String ref, Path contextDir, List<String> dnsServers,
                                  boolean omitNamedNetwork, boolean resourceCaps) {
        List<String> argv = new ArrayList<>(14);
        argv.add(cliPath);
        argv.add("build");
        // Bases are pulled, when the allow-list permits, before this argv runs.
        argv.add("--pull=never");
        if (resourceCaps) {
            argv.add("--memory");
            argv.add(BUILD_MEMORY);
            argv.add("--cpu-period");
            argv.add(BUILD_CPU_PERIOD);
            argv.add("--cpu-quota");
            argv.add(BUILD_CPU_QUOTA);
        }
        argv.add("--ulimit");
        argv.add(BUILD_FSIZE_ULIMIT);
        argv.add("--ulimit");
        argv.add(BUILD_NPROC_ULIMIT);
        argv.add("--cap-drop=ALL");
        for (String cap : BUILD_CAP_ADD) {
            argv.add("--cap-add=" + cap);
        }
        argv.add("--security-opt=no-new-privileges");
        // Rootful builds join sqs-build; rootless Buildah rejects named networks, and DEGRADED
        // hosts omit the network token as well.
        if (!omitNamedNetwork) {
            argv.add("--network");
            argv.add(SandboxNetworks.BUILD);
        }
        // Pinned resolvers: dependency fetch legitimately resolves PUBLIC hosts, and the pins keep that
        // working while the bridge gateway's forwarder (→ the host's internal DNS) is never consulted.
        // This argv is fully daemon-built (no attacker tail), and SandboxNetworkGuard.validateBuildNetwork
        // accepts daemon-owned --dns before the context.
        String safeRef = HardeningArgs.requireSafeImageRef(ref);
        for (String dns : com.studioquack.sqs.sandbox.egress.SandboxDns.validate(dnsServers)) {
            argv.add("--dns");
            argv.add(dns);
        }
        Path buildFile = validatedBuildFile(contextDir);
        argv.add("-f");
        argv.add(buildFile.toString());
        argv.add("-t");
        argv.add(safeRef);
        argv.add(contextDir.toAbsolutePath().normalize().toString());
        // Build-time --network allows only sqs-build|none on rootful ENFORCED hosts, or no network
        // token when building on a rootless or DEGRADED host.
        SandboxNetworkGuard.validateBuildNetwork(argv, omitNamedNetwork);
        return List.copyOf(argv);
    }

    /** Reads and allow-list-checks the Containerfile Buildah will compile. */
    private static Path validatedBuildFile(Path contextDir) {
        Path file = ContainerfilePolicy.resolveBuildFile(contextDir);
        if (file == null) {
            throw new IllegalArgumentException("Containerfile is missing");
        }
        try {
            ContainerfilePolicy.validate(Files.readString(file));
        } catch (IOException e) {
            throw new IllegalArgumentException("Containerfile is missing");
        }
        return file.toAbsolutePath().normalize();
    }

    /**
     * Ensure + argv. Shared by {@link #runBuild} and {@link #buildSync} so both paths pin {@code
     * sqs-build}, DNS, and caps through {@link #buildArgv}.
     */
    private List<String> prepareBuildArgv(String buildId, String ref, boolean resourceCaps) {
        // Rootless Buildah rejects named networks ("cannot use networks as rootless") even when
        // egress rules are enforced inside the rootless namespace. Both DEGRADED hosts and rootless
        // builders omit --network and rely on the default private build network namespace.
        boolean degraded = egressManager != null
                && egressManager.readiness().state() == EgressReadiness.State.DEGRADED;
        boolean rootless = !degraded && rootlessBuilder();
        boolean omitNamedNetwork = degraded || rootless;
        if (omitNamedNetwork) {
            if (rootless) {
                SandboxNetworkEnsure.installRootlessPastaGuard();
            }
            log.warn("oci-build {} buildId={} ref={} — building without a named network; "
                    + "sqs-build isolation is not enforceable for this build",
                    degraded ? "DEGRADED network posture" : "rootless builder", buildId, ref);
        } else {
            // Drive the ensure through the injected OciCli seam, not the static CliRunner, so this
            // stays unit-testable against FakeOciCli with no runtime on the box.
            SandboxNetworkEnsure.ensure(cli.cliPath(), SandboxNetworks.BUILD, (argv, timeout) -> {
                OciCli.Result r = cli.run(argv, timeout);
                // Stdout required: ensure inspects isolate/subnet before caching or migrating.
                return new SandboxNetworkEnsure.ExecResult(r.ok(), r.exitCode(), r.stdout(), r.stderr());
            });
        }
        Path contextDir = contextStore.contextDir(buildId);
        return buildArgv(cli.cliPath(), ref, contextDir, dnsServers, omitNamedNetwork, resourceCaps);
    }

    /** Cached answer of {@link #rootlessBuilder()}; null until one probe has succeeded. */
    private volatile Boolean rootlessBuilderCache;

    /**
     * True only when {@code podman info} positively reports a rootless engine, which cannot honour
     * {@code --network sqs-build}. Unparseable or failed probes are not cached.
     */
    private boolean rootlessBuilder() {
        Boolean known = rootlessBuilderCache;
        if (known != null) {
            return known;
        }
        OciCli.Result r = cli.run(List.of(cli.cliPath(), "info", "--format", "{{.Host.Security.Rootless}}"),
                Duration.ofSeconds(15));
        if (!r.ok() || r.stdout() == null) {
            return false;
        }
        String out = r.stdout().trim();
        if ("true".equalsIgnoreCase(out)) {
            rootlessBuilderCache = true;
            return true;
        }
        if ("false".equalsIgnoreCase(out)) {
            rootlessBuilderCache = false;
            return false;
        }
        return false;
    }

    /**
     * Determines cgroup {@code memory} + {@code cpu} controller availability strictly from trusted
     * runtime/kernel metadata ({@code podman info} and Linux {@code /sys/fs/cgroup}), never from
     * untrusted {@code podman build} {@code RUN} output.
     */
    private boolean buildResourceCapsSupported() {
        if (!CgroupCaps.applies(CgroupCaps.Controller.MEMORY)
                || !CgroupCaps.applies(CgroupCaps.Controller.CPU)) {
            return false;
        }
        Boolean known = trustedBuildCapsCache;
        if (known != null) {
            return known;
        }
        OciCli.Result r = cli.run(List.of(
                        cli.cliPath(), "info", "--format",
                        "{{.Host.CgroupsVersion}}|{{json .Host.CgroupControllers}}"),
                Duration.ofSeconds(15));
        if (!r.ok() || r.stdout() == null) {
            return true;
        }
        String out = r.stdout().trim();
        int sep = out.indexOf('|');
        if (sep < 0) {
            // Unstructured stub responder in unit tests — keep full resource caps enabled.
            return true;
        }
        String cgroupsVersion = out.substring(0, sep).trim().toLowerCase(Locale.ROOT);
        String controllersJson = out.substring(sep + 1).trim();
        Boolean supported = null;
        if ("v1".equals(cgroupsVersion)) {
            if (rootlessBuilder()) {
                supported = false;
            } else if (controllersJson.startsWith("[")) {
                List<String> list = parseRepoTags(controllersJson);
                if (list != null && !list.isEmpty()) {
                    Set<CgroupCaps.Controller> parsed = CgroupCaps.parseControllers(String.join(" ", list));
                    supported = parsed.contains(CgroupCaps.Controller.MEMORY)
                            && parsed.contains(CgroupCaps.Controller.CPU);
                } else {
                    supported = true;
                }
            } else {
                supported = true;
            }
        } else if (controllersJson.startsWith("[")) {
            List<String> list = parseRepoTags(controllersJson);
            if (list != null) {
                Set<CgroupCaps.Controller> parsed = CgroupCaps.parseControllers(String.join(" ", list));
                supported = parsed.contains(CgroupCaps.Controller.MEMORY)
                        && parsed.contains(CgroupCaps.Controller.CPU);
            }
        } else if ("null".equals(controllersJson)) {
            Set<CgroupCaps.Controller> hostControllers = CgroupCaps.probeLinuxCgroupV2Controllers(
                    Path.of("/proc/self/cgroup"), Path.of("/sys/fs/cgroup"));
            if (hostControllers != null) {
                supported = hostControllers.contains(CgroupCaps.Controller.MEMORY)
                        && hostControllers.contains(CgroupCaps.Controller.CPU);
            }
        }
        if (supported == null) {
            return true;
        }
        trustedBuildCapsCache = supported;
        if (!supported && degradedBuildCapsLogged.compareAndSet(false, true)) {
            log.warn("oci-build: trusted runtime probe indicates memory/cpu cgroup controllers "
                    + "are unavailable on this host; building without --memory/--cpu caps (degraded posture)");
        }
        return supported;
    }

    /**
     * Runs the build with {@code --memory}/{@code --cpu-*} caps whenever the trusted host probe
     * supports them. Untrusted {@code podman build} output is never scraped to disable caps.
     */
    private OciBuildLogStreamer.Outcome streamBuild(String buildId, String ref, int wallSecs,
                                                    OciBuildLogStreamer.ChunkSink sink, boolean engineRecipe) {
        // Refuse a base image whose stored config carries an ONBUILD trigger.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(Math.max(1, wallSecs));
        validateContainerfile(buildId, deadline, sink, engineRecipe);
        boolean caps = buildResourceCapsSupported();
        Duration left = BaseImageGuard.remaining(deadline);
        if (left.toMillis() < 1) {
            return new OciBuildLogStreamer.Outcome(-1, true, "build timed out");
        }
        return streamer.run(prepareBuildArgv(buildId, ref, caps), left, sink);
    }

    /**
     * Reject a Containerfile whose RUN flags can escape the build sandbox. Missing file fails closed:
     * podman would fail too, but only after the network is up.
     */
    private void validateContainerfile(String buildId, long deadlineNanos, OciBuildLogStreamer.ChunkSink sink,
                                        boolean engineRecipe) {
        Path contextDir = contextStore.contextDir(buildId);
        Path file = ContainerfilePolicy.resolveBuildFile(contextDir);
        if (file == null) {
            throw new IllegalStateException("Containerfile: build context has no Containerfile or Dockerfile");
        }
        try {
            String text = java.nio.file.Files.readString(file);
            List<ImageAdmission.ImageRef> bases = ContainerfilePolicy.externalBaseImages(text);
            BaseImageGuard.refuseOnBuild(bases, cli.cliPath(), deadlineNanos, INSPECT_TIMEOUT,
                    (argv, timeout) -> {
                        if (argv.size() > 1 && "pull".equals(argv.get(1))) {
                            if (sink != null) {
                                try {
                                    sink.onChunk("pulling " + argv.get(argv.size() - 1) + "\n");
                                } catch (Exception ignored) {
                                    // A sink failure does not skip the pull.
                                }
                            }
                            OciBuildLogStreamer.Outcome outcome = streamer.run(argv, timeout, sink);
                            if (outcome == null) {
                                return new ImageAdmission.CallResult(-1, false, "", "");
                            }
                            return new ImageAdmission.CallResult(
                                    outcome.exitCode(), outcome.timedOut(), "", outcome.lastErrorLine());
                        }
                        OciCli.Result result = cli.run(argv, timeout);
                        return new ImageAdmission.CallResult(
                                result.exitCode(), result.timedOut(), result.stdout(), result.stderr());
                    },
                    null, engineRecipe);
        } catch (java.io.IOException e) {
            throw new IllegalStateException("Containerfile: could not read " + file.getFileName());
        }
    }

    private void runBuild(BuildRequest req) {
        String envId = req.envId();
        String buildId = req.buildId();
        String ref = req.ref();
        try {
            ref = HardeningArgs.requireSafeImageRef(ref);
            final String safeRef = ref;
            if (!contextStore.contextExists(buildId)) {
                progress.report(envId, buildId, safeRef, "building", null, "build context missing");
                reportFailed(envId, buildId, safeRef, "build context missing");
                return;
            }
            progress.report(envId, buildId, safeRef, "building", null, null);
            if (!cli.available() || cli.cliPath() == null || cli.cliPath().isBlank()) {
                reportFailed(envId, buildId, safeRef, "OCI runtime unavailable");
                return;
            }
            // Builds attach sqs-build; refuse while overlay egress is UNAVAILABLE.
            if (egressManager != null) {
                EgressReadiness readiness = egressManager.readiness();
                if (!readiness.internetAllowed()) {
                    reportFailed(envId, buildId, safeRef,
                            readiness.refusalMessage());
                    return;
                }
            }
            int wallSecs = req.wallClockSeconds() > 0
                    ? req.wallClockSeconds() : DEFAULT_WALL_CLOCK_SECONDS;
            // Snapshot the current image id before build; tag reuse leaves it dangling only when the rebuild
            // succeeds with a different id.
            String previousImageId = resolveImageId(safeRef);
            OciBuildLogStreamer.Outcome outcome = streamBuild(buildId, safeRef, wallSecs,
                    chunk -> progress.report(envId, buildId, safeRef, "streaming", chunk, null), false);

            if (outcome != null && outcome.exitCode() == 0 && !outcome.timedOut()) {
                String newImageId = resolveImageId(safeRef);
                // Recycle before rmi so live containers release the superseded id.
                // Identical old/new ids means the image did not change — no bounce.
                boolean imageUnchanged = previousImageId != null && !previousImageId.isBlank()
                        && newImageId != null && !newImageId.isBlank()
                        && previousImageId.equals(newImageId);
                if (!imageUnchanged) {
                    recycleAfterSuccessfulBuild(envId, safeRef);
                }
                deleteSupersededImage(safeRef, previousImageId, newImageId);
                String digest = newImageId != null ? newImageId : inspectDigest(safeRef);
                digestReporter.report(envId, safeRef, digest, "ACTIVE", null, buildId);
                progress.report(envId, buildId, safeRef, "building", null, "build complete");
                log.info("oci-build ok buildId={} ref={} digest={}", buildId, safeRef, digest);
                return;
            }

            // Failure must not delete: the tag never moved off the last working image.
            String err = failureMessage(outcome);
            reportFailed(envId, buildId, safeRef, err);
            log.warn("oci-build failed buildId={} ref={} err={}", buildId, safeRef, err);
        } catch (Exception ex) {
            // Same as failure path: leave any previously tagged working image alone.
            reportFailed(envId, buildId, ref, message(ex));
            log.warn("oci-build exception buildId={} ref={}: {}", buildId, ref, ex.toString());
        } finally {
            // ALWAYS delete staged context (success, failure, missing, reject path above).
            contextStore.deleteContext(buildId);
        }
    }

    /**
     * Current image id for {@code ref}, or {@code null} when absent / unparseable. Used for
     * previous/new comparison — shapes and ids only, never build context.
     */
    String resolveImageId(String ref) {
        String safeRef = HardeningArgs.requireSafeImageRef(ref);
        if (!cli.available() || cli.cliPath() == null) {
            return null;
        }
        try {
            OciCli.Result r = cli.run(List.of(cli.cliPath(), "image", "inspect",
                    "--format", "{{.Id}}", "--", safeRef), INSPECT_TIMEOUT);
            if (r.ok() && !r.out().isEmpty()) {
                return r.out();
            }
            return null;
        } catch (Exception e) {
            log.debug("oci-build resolveImageId failed ref={}: {}", safeRef, e.toString());
            return null;
        }
    }

    String inspectDigest(String ref) {
        String safeRef = HardeningArgs.requireSafeImageRef(ref);
        try {
            String id = resolveImageId(safeRef);
            if (id != null) {
                return id;
            }
            // Fallback: first RepoDigests entry when Id format is empty.
            OciCli.Result digests = cli.run(List.of(cli.cliPath(), "image", "inspect",
                    "--format", "{{range .RepoDigests}}{{.}}{{end}}", "--", safeRef), INSPECT_TIMEOUT);
            return digests.ok() && !digests.out().isEmpty() ? digests.out() : null;
        } catch (Exception e) {
            log.warn("oci-build inspect failed ref={}: {}", safeRef, e.toString());
            return null;
        }
    }

    /**
     * Best-effort bounce of a live stateful instance and cooldown of idle warm-pool slots after a
     * successful rebuild. Never throws; never reports FAILED.
     */
    private void recycleAfterSuccessfulBuild(String envId, String ref) {
        if (ref == null || ref.isBlank()) {
            return;
        }
        if (statefulInstances != null) {
            try {
                statefulInstances.recycleForImage(envId, ref);
            } catch (Exception e) {
                log.warn("oci-build recycle skipped envId={} ref={}: {}",
                        envId, ref, e.toString());
            }
        }
        if (warmPool != null) {
            try {
                warmPool.invalidateImage(ref);
            } catch (Exception e) {
                log.warn("oci-build warm-pool invalidate skipped envId={} ref={}: {}",
                        envId, ref, e.toString());
            }
        }
    }

    /**
     * After a successful rebuild, drop the previous image id only when it is dangling (no RepoTags
     * other than the rebuilt {@code ref}). Inspect/parse failure skips {@code rmi} (fail-safe toward
     * retention).
     */
    private void deleteSupersededImage(String ref, String previousImageId, String newImageId) {
        if (previousImageId == null || previousImageId.isBlank()
                || newImageId == null || newImageId.isBlank()
                || previousImageId.equals(newImageId)
                || !cli.available() || cli.cliPath() == null) {
            return;
        }
        if (previousImageHasOtherTags(previousImageId, ref)) {
            return;
        }
        try {
            OciCli.Result r = cli.run(List.of(cli.cliPath(), "rmi", previousImageId), RMI_TIMEOUT);
            if (r.ok()) {
                log.info("oci-build removed superseded image ref={} oldId={}",
                        ref, shortId(previousImageId));
                return;
            }
            log.warn("oci-build superseded-image cleanup skipped ref={} oldId={} (in use?): {}",
                    ref, shortId(previousImageId), r.firstErrLine());
        } catch (Exception e) {
            log.warn("oci-build superseded-image cleanup skipped ref={} oldId={}: {}",
                    ref, shortId(previousImageId), e.toString());
        }
    }

    /**
     * {@code true} when the previous id still carries a tag other than {@code rebuiltRef},
     * or when inspect/parse fails (retain). {@code false} only for a dangling id — empty
     * RepoTags, or only the rebuilt ref which has already moved to the new id.
     */
    private boolean previousImageHasOtherTags(String previousImageId, String rebuiltRef) {
        try {
            OciCli.Result r = cli.run(List.of(cli.cliPath(), "image", "inspect",
                    "--format", "{{json .RepoTags}}", previousImageId), INSPECT_TIMEOUT);
            if (!r.ok()) {
                log.warn("oci-build superseded-image inspect skipped rmi ref={} oldId={}: {}",
                        rebuiltRef, shortId(previousImageId), r.firstErrLine());
                return true;
            }
            List<String> tags = parseRepoTags(r.out());
            if (tags == null) {
                log.warn("oci-build superseded-image RepoTags unparseable; skipping rmi ref={} oldId={}",
                        rebuiltRef, shortId(previousImageId));
                return true;
            }
            for (String tag : tags) {
                if (tag != null && !tag.isBlank() && !tag.equals(rebuiltRef)) {
                    log.info("oci-build keeping image still tagged ref={} oldId={} remainingTag={}",
                            rebuiltRef, shortId(previousImageId), tag);
                    return true;
                }
            }
            return false;
        } catch (Exception e) {
            log.warn("oci-build superseded-image inspect skipped rmi ref={} oldId={}: {}",
                    rebuiltRef, shortId(previousImageId), e.toString());
            return true;
        }
    }

    /** JSON array of RepoTags. {@code null} means unparseable (caller skips rmi). */
    private static List<String> parseRepoTags(String raw) {
        if (raw == null) {
            return null;
        }
        String t = raw.trim();
        if (t.isEmpty()) {
            return null;
        }
        if ("null".equals(t)) {
            return List.of();
        }
        try {
            List<String> parsed = JSON.readValue(t, STRING_LIST);
            return parsed == null ? List.of() : parsed;
        } catch (Exception e) {
            return null;
        }
    }

    private static String shortId(String id) {
        return id == null ? "" : id.substring(0, Math.min(12, id.length()));
    }

    /** Reports terminal FAILED, with the error text as the build log, and never throws. */
    public void reportTerminalFailure(String envId, String buildId, String ref, String error) {
        String detail = boundError(error);
        try {
            if (digestReporter != null) {
                // A progress log alone leaves the image row BUILDING.
                digestReporter.report(envId, ref, null, "FAILED", detail, buildId);
            }
        } catch (Exception ex) {
            log.warn("oci-build terminal status report skipped buildId={}: {}", buildId, ex.toString());
        }
        try {
            if (progress != null) {
                progress.report(envId, buildId, ref, "FAILED", detail, detail);
            }
        } catch (Exception ex) {
            log.warn("oci-build terminal progress report skipped buildId={}: {}", buildId, ex.toString());
        }
    }

    private void reportFailed(String envId, String buildId, String ref, String error) {
        digestReporter.report(envId, ref, null, "FAILED", boundError(error), buildId);
    }

    private static String failureMessage(OciBuildLogStreamer.Outcome outcome) {
        if (outcome == null) {
            return "build failed";
        }
        if (outcome.timedOut()) {
            return "build timed out";
        }
        if (outcome.lastErrorLine() != null && !outcome.lastErrorLine().isBlank()) {
            return outcome.lastErrorLine();
        }
        return "build failed (exit " + outcome.exitCode() + ")";
    }

    private static void appendSyncLog(StringBuilder buf, String chunk) {
        if (chunk == null || chunk.isEmpty()) {
            return;
        }
        synchronized (buf) {
            int room = MAX_SYNC_LOG_CHARS - buf.length();
            if (room <= 0) {
                return;
            }
            if (chunk.length() <= room) {
                buf.append(chunk);
            } else {
                buf.append(chunk, 0, room);
            }
        }
    }

    private static String snapshotSyncLog(StringBuilder buf) {
        synchronized (buf) {
            return buf.toString();
        }
    }

    private static String boundError(String error) {
        if (error == null || error.isBlank()) {
            return "build failed";
        }
        return error.length() <= MAX_ERROR_CHARS ? error : error.substring(0, MAX_ERROR_CHARS);
    }

    private static String message(Throwable t) {
        return t.getMessage() == null ? t.toString() : t.getMessage();
    }

    private static ExecutorService defaultExecutor() {
        ThreadFactory factory = r -> {
            Thread t = new Thread(r, "oci-build-" + THREAD_SEQ.incrementAndGet());
            t.setDaemon(true);
            return t;
        };
        // core=1, max=2, queue=8 — reject when saturated (submit() reports FAILED).
        return new ThreadPoolExecutor(
                1, 2,
                60L, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(8),
                factory,
                new ThreadPoolExecutor.AbortPolicy());
    }

    private static ExecutorService defaultSyncExecutor() {
        ThreadFactory factory = r -> {
            Thread t = new Thread(r, "oci-build-sync-" + SYNC_THREAD_SEQ.incrementAndGet());
            t.setDaemon(true);
            return t;
        };
        // Dedicated lane so synchronous platform/trial builds never queue behind user builds.
        return new ThreadPoolExecutor(
                1, 1,
                60L, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(4),
                factory,
                new ThreadPoolExecutor.AbortPolicy());
    }

    @PreDestroy
    void shutdown() {
        executor.shutdownNow();
        if (syncExecutor != executor) {
            syncExecutor.shutdownNow();
        }
    }

    /** Process-exec seam so tests drive success/failure without a real podman build. */
    @FunctionalInterface
    public interface BuildStreamer {
        OciBuildLogStreamer.Outcome run(List<String> argv, Duration wallClock,
                                        OciBuildLogStreamer.ChunkSink sink);
    }
}
