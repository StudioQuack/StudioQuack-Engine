package com.studioquack.sqs.deps;

import com.studioquack.sqs.sandbox.EgressPolicy;
import com.studioquack.sqs.sandbox.SandboxLanguage;
import com.studioquack.sqs.sandbox.egress.SandboxDns;
import com.studioquack.sqs.sandbox.egress.SandboxEgressManager;
import com.studioquack.sqs.sandbox.oci.CgroupCaps;
import com.studioquack.sqs.sandbox.oci.SandboxHostBudget;
import com.studioquack.sqs.sandbox.oci.SandboxNetworkEnsure;
import com.studioquack.sqs.sandbox.oci.SandboxNetworks;
import com.studioquack.sqs.sandbox.oci.SeccompProfile;
import com.studioquack.sqs.sandbox.oci.ShExec;
import com.studioquack.sqs.sandbox.runtime.CliRunner;
import com.studioquack.sqs.sandbox.runtime.ContainerEnv;
import com.studioquack.sqs.sandbox.runtime.ContainerRuntime;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.lang.Nullable;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The daemon-side dependency install pipeline. Consumes the live {@link DependencyManifestHolder}
 * and, per entry, runs the correct package manager into a daemon-managed runtime directory,
 * driving each entry through {@code queued → installing → installed/failed} and echoing every.
 */
@Slf4j
@Component
public class DependencyInstaller {

    /** Terminal + transitional states echoed to the BE (match {@code EnvironmentDependencyDto.state}). */
    static final String STATE_INSTALLING = "installing";
    static final String STATE_INSTALLED = "installed";
    static final String STATE_FAILED = "failed";

    /** Bounded failure-message budget (last N chars of stderr) so a chatty build can't bloat the row. */
    private static final int MAX_MESSAGE_CHARS = 4_096;

    /** Container env variable carrying the validated package spec via mode-0600 {@code --env-file}. */
    static final String CONTAINER_DEP_SPEC_ENV = "SQ_DEP_SPEC";

    /** Size cap (MiB) for the in-container {@code /tmp} tmpfs scratch mount. */
    private static final int INSTALL_TMP_MB = 256;

    /** Maximum extracted archive bytes accepted from an install container (2 GiB hard ceiling). */
    private static final long MAX_STAGE_EXTRACT_BYTES = 2L * 1024 * 1024 * 1024;

    /**
     * Anchored, so it rejects a leading {@code -} (option injection), path separators, whitespace and
     * every shell metacharacter. This is the arg-safety gate.
     */
    private static final Pattern NAME =
            Pattern.compile("^(@[A-Za-z0-9._-]+/)?[A-Za-z0-9][A-Za-z0-9._-]*(\\[[A-Za-z0-9,._-]+])?$");

    /** Exact version token (PEP 440-ish / semver); NO range operators, whitespace or metacharacters. */
    private static final Pattern VERSION = Pattern.compile("^[A-Za-z0-9][A-Za-z0-9.+!_-]*$");

    private final DependencyManifestHolder holder;
    private final DependencyStatusReporter reporter;
    private final DepsConfig config;
    private final InstallRunner runner;
    private final ExecutorService executor;
    /**
     * Deps install INSIDE a linux container so wheels match the sandbox platform. Null or unavailable
     * fails closed — there is no host pip/npm path.
     */
    private final ContainerRuntime containerRuntime;
    /** Production ensures {@code sqs-build}. Tests leave this false so they never touch podman. */
    private final boolean ensureBuildNetwork;
    /** Defaults 2048 MiB / 2 CPUs; pids follows the sandbox cap. */
    private int installMemoryMb = 2048;
    private double installCpus = 2.0;
    private int installPids = 1024;
    private List<String> installDns = SandboxDns.defaults();
    /** In-flight install container names by key, so a removed (cancelled) dep can be force-killed. */
    private final ConcurrentHashMap<String, String> inFlightContainer = new ConcurrentHashMap<>();

    /** Tuple keys we have installed this process (key → digest); prevents re-install churn. */
    private final ConcurrentHashMap<String, String> installedKeys = new ConcurrentHashMap<>();
    /** Tuple keys with an in-flight install; prevents duplicate concurrent installs of the same entry. */
    private final Set<String> inFlight = ConcurrentHashMap.newKeySet();
    /** One-shot guard for the on-disk cache discovery (runs once, after the channel is up). */
    private final AtomicBoolean discoveryDone = new AtomicBoolean(false);

    /** Absent in unit tests: installs then keep their current behavior. */
    private SandboxEgressManager egressManager;

    private static final Set<String> PYTHON_STDLIB = Set.of(
            "sys", "os", "json", "ssl", "urllib", "http", "encodings", "importlib", "pathlib",
            "subprocess", "socket", "hashlib", "base64", "ctypes", "pickle", "site", "posix", "nt",
            "__future__", "asyncio", "email", "xml", "html", "wsgiref", "venv");

    @Autowired
    public DependencyInstaller(DependencyManifestHolder holder,
                               DependencyStatusReporter reporter,
                               Environment environment,
                               ContainerRuntime containerRuntime) {
        this(holder, reporter, DepsConfig.fromEnvironment(environment), null,
                defaultExecutor(DepsConfig.fromEnvironment(environment).maxParallel()), containerRuntime, true);
        int memory = environment.getProperty("sqs.deps.install-memory-mb", Integer.class, 2048);
        double cpus = environment.getProperty("sqs.deps.install-cpus", Double.class, 2.0);
        this.installMemoryMb = memory > 0 ? memory : 2048;
        this.installCpus = cpus > 0 ? cpus : 2.0;
        this.installPids = SandboxHostBudget.pidsLimit(
                environment.getProperty("sqs.sandbox.pids-limit", Integer.class, 1024));
        this.installDns = SandboxDns.parse(environment.getProperty(SandboxDns.CONFIG_KEY, ""));
    }

    /** When present, install containers wait until outbound network is allowed. */
    @Autowired(required = false)
    void setEgressManager(@Nullable SandboxEgressManager egressManager) {
        this.egressManager = egressManager;
    }

    /** Test constructor (host-pip mode: no container runtime). */
    DependencyInstaller(DependencyManifestHolder holder,
                        DependencyStatusReporter reporter,
                        DepsConfig config,
                        InstallRunner runner,
                        ExecutorService executor) {
        this(holder, reporter, config, runner, executor, null, false);
    }

    /** Full constructor: inject a fake {@link InstallRunner} + executor + optional container runtime. */
    DependencyInstaller(DependencyManifestHolder holder,
                        DependencyStatusReporter reporter,
                        DepsConfig config,
                        InstallRunner runner,
                        ExecutorService executor,
                        ContainerRuntime containerRuntime) {
        this(holder, reporter, config, runner, executor, containerRuntime, false);
    }

    private DependencyInstaller(DependencyManifestHolder holder,
                                DependencyStatusReporter reporter,
                                DepsConfig config,
                                InstallRunner runner,
                                ExecutorService executor,
                                ContainerRuntime containerRuntime,
                                boolean ensureBuildNetwork) {
        this.holder = holder;
        this.reporter = reporter;
        this.config = config;
        this.runner = runner;
        this.executor = executor;
        this.containerRuntime = containerRuntime;
        this.ensureBuildNetwork = ensureBuildNetwork;
    }

    /** Reconcile whatever the holder currently knows once the app is up (in-memory manifest at boot). */
    @EventListener(ApplicationReadyEvent.class)
    public void onReady() {
        if (!config.installEnabled()) {
            return;
        }
        reconcile(holder == null ? List.of() : holder.current());
    }

    /**
     * Submit installs for every entry in {@code manifest} that is not already installed. Non-blocking:
     * work runs on the background pool, so this is safe to call from the heartbeat command thread (
     * {@link com.studioquack.sqs.command.SetDepsCommandHandler}).
     */
    public void reconcile(List<DependencyEntry> manifest) {
        if (!config.installEnabled()) {
            log.info("deps: install pipeline disabled (sqs.deps.install.enabled=false); manifest not reconciled");
            return;
        }
        // Surface packages already in the on-disk cache (preloaded / from a prior install)
        // once the channel is up, so the FE library isn't empty after a fresh enrol. One-shot and
        // non-blocking (runs on the background pool), so it never stalls the heartbeat command thread.
        maybeDiscoverAsync();
        List<DependencyEntry> entries = manifest == null ? List.of() : manifest;

        Set<String> present = new HashSet<>();
        for (DependencyEntry e : entries) {
            if (e != null && e.name() != null && !e.name().isBlank()) {
                present.add(key(e));
            }
        }
        Set<String> before = new HashSet<>(installedKeys.keySet());
        installedKeys.keySet().retainAll(present);
        Set<String> removed = new HashSet<>(before);
        removed.removeAll(present);
        Set<String> rebuilt = new HashSet<>();
        for (String removedKey : removed) {
            String bucket = languageBucket(removedKey);
            if (bucket != null) {
                rebuilt.add(bucket);
            }
        }
        for (String bucket : rebuilt) {
            // A removal or downgrade must drop the old files, not leave them beside the new tree.
            rebuildLanguageBucket(bucket);
            installedKeys.keySet().removeIf(k -> bucket.equals(languageBucket(k)));
        }
        // Cancel: a dep removed from the manifest while its install is still running (the operator
        // clicked remove/cancel on an "installing" row) → force-kill its install container.
        for (String key : new HashSet<>(inFlightContainer.keySet())) {
            if (!present.contains(key)) {
                cancelInFlight(key);
            }
        }

        for (DependencyEntry entry : entries) {
            if (entry == null || entry.name() == null || entry.name().isBlank()) {
                continue;
            }
            String key = key(entry);
            // Trust a BE-reported installed row so a manifest re-push doesn't reinstall everything.
            if (STATE_INSTALLED.equalsIgnoreCase(entry.state())) {
                // An installed row often has no digest (the backend only stores one after a successful echo).
                // putIfAbsent(null) aborted the whole set-deps before any queued row was submitted.
                String digest = entry.digest();
                installedKeys.putIfAbsent(key, digest == null || digest.isBlank()
                        ? fallbackDigest(entry.name(), normaliseVersion(entry.version()))
                        : digest);
                continue;
            }
            if (installedKeys.containsKey(key)) {
                continue;
            }
            if (!inFlight.add(key)) {
                continue; // already installing this exact tuple
            }
            try {
                executor.execute(() -> {
                    try {
                        installOne(entry, key);
                    } finally {
                        inFlight.remove(key);
                    }
                });
            } catch (RejectedExecutionException reject) {
                // Pool saturated / shutting down — release the guard and report a clean failure.
                inFlight.remove(key);
                reporter.report(entry, STATE_FAILED, null, null, null,
                        "install queue saturated; will retry on the next manifest push");
            }
        }
    }

    /** The per-entry state machine: installing → (installed | failed). Never throws. */
    private void installOne(DependencyEntry entry, String key) {
        reporter.report(entry, STATE_INSTALLING, null, null, null, null);
        try {
            if (config.egress() == EgressPolicy.NONE) {
                reporter.report(entry, STATE_FAILED, null, null, null,
                        "network egress is disabled for this environment (egress=none); cannot install "
                                + entry.name());
                return;
            }
            if (egressManager != null) {
                var readiness = egressManager.readiness();
                if (readiness == null || !readiness.internetAllowed()) {
                    reporter.report(entry, STATE_FAILED, null, null, null,
                            "dependency installation requires outbound network");
                    return;
                }
            }

            String lang = entry.language() == null ? "python" : entry.language().trim().toLowerCase(Locale.ROOT);
            String name = entry.name().trim();
            String version = normaliseVersion(entry.version());

            if (!NAME.matcher(name).matches()) {
                reporter.report(entry, STATE_FAILED, null, null, null,
                        "invalid package name '" + name + "' (rejected by the arg-safety validator)");
                return;
            }
            if (!version.isEmpty() && !VERSION.matcher(version).matches()) {
                reporter.report(entry, STATE_FAILED, null, null, null,
                        "invalid version '" + entry.version() + "' — only an exact version or blank "
                                + "(latest) is installable");
                return;
            }

            switch (lang) {
                case "python", "py", "python3" -> installPython(entry, key, name, version);
                case "javascript", "js", "node", "nodejs", "typescript", "ts" ->
                        installNode(entry, key, name, version);
                default -> reporter.report(entry, STATE_FAILED, null, null, null,
                        "no installer for language '" + lang + "' on this daemon "
                                + "(supported: python, javascript, typescript)");
            }
        } catch (Exception e) {
            log.warn("deps: install failed name={} : {}", entry.name(), e.toString());
            reporter.report(entry, STATE_FAILED, null, null, null,
                    "install error: " + (e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage()));
        }
    }

    /* ------------------------------------------------------------------ */
    /* On-disk dependency-cache discovery. */
    /* ------------------------------------------------------------------ */

    /**
     * Submit the one-shot cache discovery to the background pool when (a) it has not run yet and (b)
     * the report channel is live. Called from {@link #reconcile} so the FIRST reconcile after
     * enrolment (the control plane re-pushes {@code set-deps} on enrol) triggers it — never inline on
     * the heartbeat command thread.
     */
    private void maybeDiscoverAsync() {
        if (discoveryDone.get() || !reporter.isChannelReady()) {
            return;
        }
        try {
            executor.execute(this::discoverCachedDeps);
        } catch (RejectedExecutionException ignore) {
            // Pool saturated / shutting down — a later reconcile retries (guard not yet flipped).
        }
    }

    /**
     * Scan {@code sqs.deps.root/<lang>} for packages already present in the cache and report each to
     * the BE as {@code installed} with the discovered marker, so preloaded / pre-provisioned deps show
     * up in the FE library even though the manifest never listed them. Runs at most ONCE per process
     * (guarded) and never throws.
     */
    void discoverCachedDeps() {
        if (!discoveryDone.compareAndSet(false, true)) {
            return;
        }
        try {
            int found = scanPython() + scanNode();
            log.info("deps: cache discovery reported {} cached package(s) from {}", found, config.targetRoot());
        } catch (Exception e) {
            log.debug("deps: cache discovery failed: {}", e.toString());
        }
    }

    /** pip {@code --target} layout: each {@code <name>-<version>.dist-info} dir is one installed package. */
    private int scanPython() {
        Path dir = config.targetRoot().resolve("python");
        if (!Files.isDirectory(dir)) {
            return 0;
        }
        int n = 0;
        try (var stream = Files.list(dir)) {
            for (Path p : (Iterable<Path>) stream::iterator) {
                String d = p.getFileName().toString();
                if (!d.endsWith(".dist-info") || !Files.isDirectory(p)) {
                    continue;
                }
                String base = d.substring(0, d.length() - ".dist-info".length());
                int dash = base.lastIndexOf('-');
                if (dash <= 0 || dash == base.length() - 1) {
                    continue;
                }
                String name = pep503(base.substring(0, dash));
                String version = base.substring(dash + 1);
                Path record = p.resolve("RECORD");
                if (!Files.isRegularFile(record)) {
                    // pip writes RECORD last, so a dist-info WITHOUT it is a partial/failed install.
                    // Don't claim it as "installed" — that was the "shows installed but isn't" bug.
                    log.debug("deps: skipping partial cached python package (no RECORD): {}", d);
                    continue;
                }
                String digest = null;
                Long bytes = null;
                try {
                    byte[] rec = Files.readAllBytes(record);
                    digest = sha256Hex(rec);
                    bytes = recordBytes(rec);
                } catch (IOException ignore) {
                    // best-effort metadata only — the RECORD presence already proved a complete install
                }
                if (reportDiscovered("python", name, version, digest, bytes)) {
                    n++;
                }
            }
        } catch (IOException e) {
            log.debug("deps: python cache scan failed dir={}: {}", dir, e.toString());
        }
        return n;
    }

    /** npm {@code --prefix} layout: each {@code node_modules/<pkg>/package.json} (incl. {@code @scope/pkg}). */
    private int scanNode() {
        Path nm = config.targetRoot().resolve("node").resolve("node_modules");
        if (!Files.isDirectory(nm)) {
            return 0;
        }
        int n = 0;
        try (var stream = Files.list(nm)) {
            for (Path p : (Iterable<Path>) stream::iterator) {
                String d = p.getFileName().toString();
                if (d.startsWith(".") || !Files.isDirectory(p)) {
                    continue; // .bin, .package-lock.json, etc.
                }
                if (d.startsWith("@")) {
                    try (var scoped = Files.list(p)) {
                        for (Path q : (Iterable<Path>) scoped::iterator) {
                            if (Files.isDirectory(q) && reportNodePackage(q)) {
                                n++;
                            }
                        }
                    }
                } else if (reportNodePackage(p)) {
                    n++;
                }
            }
        } catch (IOException e) {
            log.debug("deps: node cache scan failed dir={}: {}", nm, e.toString());
        }
        return n;
    }

    /** Reads {@code package.json} name+version and reports it discovered; false when unreadable. */
    private boolean reportNodePackage(Path pkgDir) {
        Path pj = pkgDir.resolve("package.json");
        if (!Files.isRegularFile(pj)) {
            return false;
        }
        try {
            String json = Files.readString(pj, StandardCharsets.UTF_8);
            String name = jsonStringField(json, "name");
            String version = jsonStringField(json, "version");
            if (name == null || name.isBlank()) {
                return false;
            }
            return reportDiscovered("javascript", name.trim(), version == null ? "" : version.trim(), null, null);
        } catch (IOException e) {
            return false;
        }
    }

    /**
     * Report one discovered package: cross-reference the live manifest for a preload flag, mark the
     * tuple installed locally so a later {@code set-deps} push won't reinstall it, and echo it to the BE.
     */
    private boolean reportDiscovered(String lang, String name, String version, String digest, Long bytes) {
        if (name == null || name.isBlank()) {
            return false;
        }
        Boolean preload = preloadFromHolder(lang, name);
        DependencyEntry entry = new DependencyEntry(lang, name, version, STATE_INSTALLED, preload,
                null, digest, null, bytes);
        installedKeys.putIfAbsent(key(entry), digest == null ? fallbackDigest(name, version) : digest);
        return reporter.reportDiscovered(entry, version, digest, bytes, preload);
    }

    /** Best-effort preload flag from the live manifest for a {@code (language,name)} — null when absent. */
    private Boolean preloadFromHolder(String lang, String name) {
        if (holder == null) {
            return null;
        }
        String wantLang = lang == null ? "" : lang.trim().toLowerCase(Locale.ROOT);
        String wantName = pep503(name);
        for (DependencyEntry e : holder.current()) {
            if (e == null || e.name() == null) {
                continue;
            }
            String el = e.language() == null ? "" : e.language().trim().toLowerCase(Locale.ROOT);
            if (el.equals(wantLang) && pep503(e.name()).equals(wantName) && Boolean.TRUE.equals(e.preload())) {
                return Boolean.TRUE;
            }
        }
        return null;
    }

    /** Extracts a top-level JSON string field value via a tolerant regex; null when absent. */
    static String jsonStringField(String json, String field) {
        if (json == null || field == null) {
            return null;
        }
        Matcher m = Pattern.compile("\"" + Pattern.quote(field) + "\"\\s*:\\s*\"((?:\\\\.|[^\"\\\\])*)\"")
                .matcher(json);
        if (m.find()) {
            return m.group(1).replace("\\\"", "\"").replace("\\/", "/").replace("\\\\", "\\");
        }
        return null;
    }

    /* ------------------------------------------------------------------ */
    /* Python (pip)                                                       */
    /* ------------------------------------------------------------------ */

    private void installPython(DependencyEntry entry, String key, String name, String version) {
        installInContainer(entry, key, name, version, true);
    }

    /* ------------------------------------------------------------------ */
    /* JavaScript / TypeScript (npm)                                      */
    /* ------------------------------------------------------------------ */

    private void installNode(DependencyEntry entry, String key, String name, String version) {
        installInContainer(entry, key, name, version, false);
    }

    private void installInContainer(DependencyEntry entry, String key, String name, String version, boolean python) {
        Path depsRoot = config.targetRoot();
        String bucket = python ? "python" : "node";
        Path target = depsRoot.resolve(bucket);
        try {
            Files.createDirectories(target);
        } catch (IOException e) {
            reporter.report(entry, STATE_FAILED, null, null, null,
                    "could not create dep target dir: " + e.getMessage());
            return;
        }
        if (!containerInstallAvailable()) {
            reporter.report(entry, STATE_FAILED, null, null, null,
                    "dependency installation requires the container runtime");
            return;
        }
        if (!ensureInstallNetwork(entry)) {
            return;
        }
        Path stageDir = null;
        try {
            stageDir = createStagingDir(depsRoot);
            String cname = registerContainerName(key);
            String packageSpec = spec(name, version, python ? "==" : "@");
            Map<String, String> env = installEnv(packageSpec);
            String image = imageFor(python ? SandboxLanguage.PYTHON : SandboxLanguage.JAVASCRIPT);
            List<String> argv = python
                    ? buildContainerPipArgv(containerRuntime.cli(), image,
                            version == null || version.isEmpty(), cname, env)
                    : buildContainerNpmArgv(containerRuntime.cli(), image, cname, env);
            log.info("deps: installing {} name={} version={} mode=container", bucket, name,
                    version.isEmpty() ? "latest" : version);
            StageRunResult run = null;
            try {
                run = executeStageInstall(argv, config.installTimeout(), env, stageDir, image);
            } finally {
                boolean timedOut = run != null && run.cliResult() != null && run.cliResult().timedOut();
                boolean extractFailed = run != null && run.extractError() != null;
                if (runner == null && (timedOut || extractFailed)) {
                    cancelInFlight(key, timedOut ? "install timed out" : "staged archive rejected");
                } else {
                    inFlightContainer.remove(key);
                }
            }
            if (run.extractError() != null) {
                log.warn("deps: staged {} archive rejected name={}: {}", bucket, name, run.extractError().toString());
                reporter.report(entry, STATE_FAILED, null, null, null,
                        "staged dependency rejected: " + run.extractError().getMessage());
                return;
            }
            CliRunner.Result result = run.cliResult();
            if (result != null && result.ok()) {
                if (run.archiveChecked() && !run.sawArchive()) {
                    log.warn("deps: staged {} install produced no archive name={}", bucket, name);
                    reporter.report(entry, STATE_FAILED, null, null, null,
                            "staged dependency rejected: install container produced no package archive");
                    return;
                }
                try {
                    validateAndMergeStagedInstall(stageDir, target, name, python);
                } catch (IOException e) {
                    log.warn("deps: staged {} install rejected name={}: {}", bucket, name, e.toString());
                    reporter.report(entry, STATE_FAILED, null, null, null,
                            "staged dependency rejected: " + e.getMessage());
                    return;
                }
            }
            finishInstall(entry, key, name, version, target, result, python);
        } catch (IOException e) {
            reporter.report(entry, STATE_FAILED, null, null, null,
                    "could not prepare dep staging dir: " + e.getMessage());
        } finally {
            deleteTreeNoFollow(stageDir);
        }
    }

    private StageRunResult executeStageInstall(List<String> argv, Duration timeout,
                                               Map<String, String> env, Path stageDir, String image) {
        if (runner != null) {
            return new StageRunResult(runner.run(argv, timeout, env), false, false, null);
        }
        return runContainerToStageDir(argv, timeout, env, stageDir, image);
    }

    StageRunResult runContainerToStageDir(List<String> argv, Duration timeout,
                                          Map<String, String> env, Path stageDir) {
        return runContainerToStageDir(argv, timeout, env, stageDir, null);
    }

    StageRunResult runContainerToStageDir(List<String> argv, Duration timeout,
                                          Map<String, String> env, Path stageDir, String image) {
        StageRunResult first = streamInstall(argv, timeout, env, stageDir);
        if (image != null && first.cliResult() != null && !first.cliResult().ok()
                && com.studioquack.sqs.sandbox.oci.ImageAdmission.reportsImageMissing(first.cliResult().stderr())) {
            try {
                com.studioquack.sqs.sandbox.oci.ImageAdmission.pullMissingProcess(
                        containerRuntime.cli(), image, timeout);
            } catch (RuntimeException e) {
                String message = e.getMessage() == null ? "image could not be pulled in time" : e.getMessage();
                return new StageRunResult(new CliRunner.Result(1, "", message, false, 0), true, false, null);
            }
            return streamInstall(argv, timeout, env, stageDir);
        }
        return first;
    }

    private StageRunResult streamInstall(List<String> argv, Duration timeout,
                                          Map<String, String> env, Path stageDir) {
        AtomicReference<SafeTarExtractor.Summary> summary = new AtomicReference<>();
        CliRunner.StreamResult streamed = CliRunner.runWithStdoutConsumer(
                argv, timeout, 256 * 1024, env,
                stdout -> summary.set(SafeTarExtractor.extract(stdout, stageDir, extractLimits())));
        Throwable err = streamed.stdoutError();
        IOException extractErr = null;
        if (err != null) {
            extractErr = err instanceof IOException io ? io : new IOException(err.getMessage(), err);
        }
        SafeTarExtractor.Summary s = summary.get();
        return new StageRunResult(streamed.result(), true, s != null && s.sawArchive(), extractErr);
    }

    /* ------------------------------------------------------------------ */
    /* Container-mode install (linux wheels; no host toolchain)           */
    /* ------------------------------------------------------------------ */

    private boolean containerInstallAvailable() {
        return containerRuntime != null && containerRuntime.available()
                && containerRuntime.cli() != null && !containerRuntime.cli().isBlank();
    }

    /** Sandbox image for the language (matches the runtime the packages must load in). */
    private String imageFor(SandboxLanguage lang) {
        String override = config.installEnabled()
                ? System.getProperty("sqs.deps.image." + lang.wire()) : null;
        return override != null && !override.isBlank() ? override : lang.defaultImage();
    }

    /** A deterministic, filesystem/CLI-safe container name for a dep key so a cancel can kill it. */
    private String registerContainerName(String key) {
        String safe = key.replaceAll("[^A-Za-z0-9_.-]", "_");
        if (safe.length() > 80) {
            safe = safe.substring(0, 80);
        }
        String name = "sq-depinstall-" + safe + "-" + Long.toHexString(System.nanoTime());
        inFlightContainer.put(key, name);
        return name;
    }

    /**
     * HOME stays {@code /tmp} so package-manager metadata never touches the read-only rootfs, and
     * {@code SQ_DEP_SPEC} carries the validated package spec via a mode-0600 {@code --env-file}.
     */
    static Map<String, String> installEnv(String packageSpec) {
        Map<String, String> env = new LinkedHashMap<>();
        env.put("HOME", "/tmp");
        env.put(CONTAINER_DEP_SPEC_ENV, packageSpec);
        return env;
    }

    int workTmpfsMb() {
        return Math.max(256, installMemoryMb - 512);
    }

    private SafeTarExtractor.Limits extractLimits() {
        long maxTotal = Math.min(MAX_STAGE_EXTRACT_BYTES, Math.max(512L, workTmpfsMb()) * 1024L * 1024L);
        return new SafeTarExtractor.Limits(
                SafeTarExtractor.DEFAULT_MAX_ENTRIES, maxTotal, SafeTarExtractor.DEFAULT_MAX_ENTRY_BYTES);
    }

    private boolean ensureInstallNetwork(DependencyEntry entry) {
        if (!ensureBuildNetwork) {
            return true;
        }
        try {
            SandboxNetworkEnsure.ensure(containerRuntime.cli(), SandboxNetworks.BUILD);
            return true;
        } catch (RuntimeException e) {
            reporter.report(entry, STATE_FAILED, null, null, null,
                    "dependency installation requires the container build network (sqs-build)");
            return false;
        }
    }

    /**
     * Hardened {@code podman run} on {@code sqs-build} with no host bind mounts. The container runs
     * as uid 65534 with a read-only rootfs and writes only to its in-container tmpfs scratch mounts.
     */
    private void appendInstallHardening(List<String> argv, Map<String, String> env) {
        argv.add("--network");
        argv.add(SandboxNetworks.BUILD);
        for (String dns : installDns) {
            argv.add("--dns");
            argv.add(dns);
        }
        argv.add("--cap-drop");
        argv.add("ALL");
        argv.add("--security-opt");
        argv.add("no-new-privileges");
        argv.add("--user");
        argv.add("65534:65534");
        argv.add("--read-only");
        argv.add("--tmpfs");
        argv.add("/tmp:rw,noexec,nosuid,nodev,size=" + INSTALL_TMP_MB + "m,mode=1777");
        argv.add("--tmpfs");
        argv.add("/work:rw,noexec,nosuid,nodev,size=" + workTmpfsMb() + "m,mode=1777");
        boolean seccompRequired = containerRuntime != null && containerRuntime.isolationEnforced();
        String seccomp = SeccompProfile.profilePath(seccompRequired);
        if (seccomp != null && !seccomp.isBlank()) {
            argv.add("--security-opt");
            argv.add("seccomp=" + seccomp);
        } else if (seccompRequired) {
            throw new IllegalStateException(
                    "dependency install: seccomp profile required but unavailable");
        }
        // A controller the host proved it cannot apply is left out (CgroupCaps).
        if (CgroupCaps.applies(CgroupCaps.Controller.PIDS)) {
            argv.add("--pids-limit");
            argv.add(Integer.toString(installPids));
        }
        if (CgroupCaps.applies(CgroupCaps.Controller.MEMORY)) {
            argv.add("--memory");
            argv.add(installMemoryMb + "m");
            argv.add("--memory-swap");
            argv.add(installMemoryMb + "m");
        }
        if (CgroupCaps.applies(CgroupCaps.Controller.CPU)) {
            argv.add("--cpus");
            argv.add(installCpus == Math.floor(installCpus)
                    ? Integer.toString((int) installCpus)
                    : Double.toString(installCpus));
        }
        ContainerEnv.appendNameOnly(argv, env);
        // Bypass image ENTRYPOINT so a custom image cannot hijack execution or write to stdout.
        argv.add("--entrypoint");
        argv.add("");
    }

    /**
     * Installs into the same tmpfs mount as {@code TMPDIR} so pip renames in-place as uid 65534,
     * sends tool diagnostics to stderr, and streams the resulting tree as a tar archive on stdout.
     */
    static String containerPipScript(boolean upgrade) {
        StringBuilder sb = new StringBuilder();
        sb.append("set -eu\n");
        sb.append("mkdir -p /work/tmp /work/target\n");
        sb.append("TMPDIR=/work/tmp python -m pip install --no-input --disable-pip-version-check ")
                .append("--no-warn-script-location --no-cache-dir --prefer-binary --only-binary :all: ")
                .append("--target /work/target ");
        if (upgrade) {
            sb.append("--upgrade ");
        }
        sb.append("-- \"$").append(CONTAINER_DEP_SPEC_ENV).append("\" </dev/null 1>&2\n");
        sb.append("rm -rf /work/tmp\n");
        sb.append("exec tar -C /work/target -cf - .\n");
        return sb.toString();
    }

    /**
     * Installs into an in-container tmpfs prefix owned by uid 65534, sends npm diagnostics to
     * stderr, and streams the resulting tree as a tar archive on stdout.
     */
    static String containerNpmScript() {
        return String.join("\n",
                "set -eu",
                "mkdir -p /work/tmp /work/target",
                "TMPDIR=/work/tmp npm install --ignore-scripts --prefix /work/target "
                        + "--cache /work/tmp/.npm --no-audit --no-fund --save=false "
                        + "-- \"$" + CONTAINER_DEP_SPEC_ENV + "\" </dev/null 1>&2",
                "rm -rf /work/tmp",
                "exec tar -C /work/target -cf - .",
                "");
    }

    /**
     * Pip inside the sandbox image. The validated spec stays in {@code SQ_DEP_SPEC} after {@code --}
     * and the container receives no host bind mount.
     */
    List<String> buildContainerPipArgv(String cli, String image, boolean upgrade,
                                       String containerName, Map<String, String> env) {
        List<String> argv = new ArrayList<>();
        argv.add(cli);
        argv.add("run");
        argv.add("--rm");
        argv.add("--name");
        argv.add(containerName);
        appendInstallHardening(argv, env);
        argv.add("--pull=never");
        argv.add(com.studioquack.sqs.sandbox.oci.ImageAdmission.admit(image));
        argv.add("sh");
        argv.add("-c");
        argv.add(ShExec.plantAndExec(containerPipScript(upgrade), "sq_dep_pip"));
        return argv;
    }

    /** npm inside the sandbox image. The validated spec stays in {@code SQ_DEP_SPEC} after {@code --}. */
    List<String> buildContainerNpmArgv(String cli, String image,
                                       String containerName, Map<String, String> env) {
        List<String> argv = new ArrayList<>();
        argv.add(cli);
        argv.add("run");
        argv.add("--rm");
        argv.add("--name");
        argv.add(containerName);
        appendInstallHardening(argv, env);
        argv.add("--pull=never");
        argv.add(com.studioquack.sqs.sandbox.oci.ImageAdmission.admit(image));
        argv.add("sh");
        argv.add("-c");
        argv.add(ShExec.plantAndExec(containerNpmScript(), "sq_dep_npm"));
        return argv;
    }

    /** Force-kill an in-flight install container for a removed/aborted dep key. Best-effort. */
    private void cancelInFlight(String key) {
        cancelInFlight(key, "dep removed from manifest");
    }

    private void cancelInFlight(String key, String reason) {
        String cname = inFlightContainer.remove(key);
        if (cname == null || !containerInstallAvailable()) {
            return;
        }
        try {
            CliRunner.run(List.of(containerRuntime.cli(), "rm", "-f", cname), Duration.ofSeconds(15));
            log.info("deps: cancelled in-flight install container={} ({})", cname, reason);
        } catch (Exception e) {
            log.debug("deps: cancel of {} failed (non-fatal): {}", cname, e.getMessage());
        }
    }

    /** Common terminal handling: map a {@link CliRunner.Result} to an installed/failed report. */
    private void finishInstall(DependencyEntry entry, String key, String name, String version,
                               Path target, CliRunner.Result result, boolean python) {
        if (result == null) {
            reporter.report(entry, STATE_FAILED, null, null, null, "installer produced no result");
            return;
        }
        if (result.timedOut()) {
            log.warn("deps: install TIMED OUT name={} version={} after {}ms (raise sqs.deps.install-timeout-ms "
                    + "or remove the dep to cancel)", name, version, config.installTimeout().toMillis());
            reporter.report(entry, STATE_FAILED, null, null, null,
                    "install timed out after " + config.installTimeout().toMillis() + "ms");
            return;
        }
        if (!result.ok()) {
            // Log the full diagnostic on the daemon so operators can see WHY it failed (the BE row only
            // carries a bounded tail). stdout+stderr both, since pip writes resolver errors to stdout.
            log.warn("deps: install FAILED name={} version={} exit={}\n--- stdout ---\n{}\n--- stderr ---\n{}",
                    name, version, result.exitCode(), result.stdout(), result.stderr());
            reporter.report(entry, STATE_FAILED, null, null, null, tail(result.stderr(), result.stdout()));
            return;
        }
        // Success — resolve the concrete version + a content digest for the row.
        String resolved = parseInstalledVersion(result.stdout(), name);
        if (resolved == null || resolved.isBlank()) {
            resolved = parseInstalledVersion(result.stderr(), name);
        }
        Installed info = python ? resolveInstalledPython(target, name) : null;
        if (info != null && info.version() != null && !info.version().isBlank()) {
            resolved = info.version();
        }
        if ((resolved == null || resolved.isBlank()) && !version.isEmpty()) {
            resolved = version;
        }
        String digest = info != null && info.digest() != null
                ? info.digest()
                : fallbackDigest(name, resolved == null ? version : resolved);
        Long bytes = info == null ? null : info.bytes();
        // The sandbox container runs as uid 65534 (nobody) and mounts this tree read-only. pip/npm write
        // with the daemon umask, so a restrictive umask leaves the packages unreadable to the container
        // user (imports then fail even though the dir is mounted).
        ensureWorldReadable(target);
        // Remember the tuple only after the BE accepts the echo. A dropped POST would otherwise
        // leave the row queued forever: the next set-deps would see installedKeys and skip it.
        boolean echoed = reporter.report(entry, STATE_INSTALLED, resolved, digest, bytes,
                resolved == null || resolved.isBlank() ? null : "resolved " + resolved);
        if (echoed) {
            installedKeys.put(key, digest);
        } else {
            log.warn("deps: {} installed on disk but the status echo was not accepted; "
                    + "the next manifest push will retry", name);
        }
    }

    private Path createStagingDir(Path depsRoot) throws IOException {
        Files.createDirectories(depsRoot);
        Path stageDir = Files.createTempDirectory(depsRoot, ".stage-");
        try {
            // Restrict staging to the daemon user; containers never mount this directory.
            Files.setPosixFilePermissions(stageDir, PosixFilePermissions.fromString("rwx------"));
        } catch (UnsupportedOperationException | IOException ignore) {
            // Non-POSIX or restricted filesystem: default permissions apply.
        }
        return stageDir;
    }

    /**
     * Inspects staged entries on the host without following symlinks, rejects any symlink escaping
     * {@code stageDir}, and merges installed entries into {@code target} without letting an
     * unrelated package overwrite already-cached packages.
     */
    static void validateAndMergeStagedInstall(Path stageDir, Path target, String requestedName, boolean python)
            throws IOException {
        if (stageDir == null || !Files.isDirectory(stageDir, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        Path stageReal = stageDir.toRealPath(LinkOption.NOFOLLOW_LINKS);
        validateNoEscapingSymlinks(stageReal);
        Files.createDirectories(target);
        if (python) {
            mergeStagedPython(stageReal, target, requestedName);
        } else {
            mergeStagedNode(stageReal, target, requestedName);
        }
    }

    private static void validateNoEscapingSymlinks(Path stageReal) throws IOException {
        Files.walkFileTree(stageReal, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                if (Files.isSymbolicLink(file)) {
                    resolveSymlinkInsideRoot(stageReal, file, 0);
                }
                return FileVisitResult.CONTINUE;
            }
        });
    }

    private static Path resolveSymlinkInsideRoot(Path rootReal, Path linkPath, int depth) throws IOException {
        if (depth > 16) {
            throw new IOException("symlink loop in staged dependency: " + linkPath.getFileName());
        }
        Path linkTarget = Files.readSymbolicLink(linkPath);
        if (linkTarget.isAbsolute()) {
            throw new IOException("absolute symlink in staged dependency is not allowed: " + linkTarget);
        }
        Path cur = linkPath.getParent().toRealPath(LinkOption.NOFOLLOW_LINKS);
        for (Path part : linkTarget) {
            String seg = part.toString();
            if (seg.isEmpty() || ".".equals(seg)) {
                continue;
            }
            if ("..".equals(seg)) {
                cur = cur.getParent();
                if (cur == null || !cur.startsWith(rootReal)) {
                    throw new IOException("symlink escapes staging directory: " + linkTarget);
                }
                continue;
            }
            Path next = cur.resolve(part).normalize();
            if (!next.startsWith(rootReal)) {
                throw new IOException("symlink escapes staging directory: " + linkTarget);
            }
            if (Files.isSymbolicLink(next)) {
                cur = resolveSymlinkInsideRoot(rootReal, next, depth + 1);
            } else {
                cur = next;
            }
        }
        return cur;
    }

    private static void mergeStagedPython(Path stageDir, Path target, String requestedName) throws IOException {
        rejectPythonStage(stageDir);
        String wantPep = pep503(requestedName);
        try (var stream = Files.list(stageDir)) {
            for (Path child : (Iterable<Path>) stream::iterator) {
                String fname = child.getFileName().toString();
                if ("bin".equals(fname) && Files.isDirectory(child, LinkOption.NOFOLLOW_LINKS)) {
                    Path dstBin = target.resolve("bin");
                    Files.createDirectories(dstBin);
                    try (var bins = Files.list(child)) {
                        for (Path binChild : (Iterable<Path>) bins::iterator) {
                            Path dstChild = dstBin.resolve(binChild.getFileName());
                            if (!Files.exists(dstChild, LinkOption.NOFOLLOW_LINKS)) {
                                moveEntryNoFollow(binChild, dstChild);
                            }
                        }
                    }
                    continue;
                }
                Path dst = target.resolve(fname);
                if (matchesPythonPackageEntry(fname, wantPep)) {
                    if (fname.endsWith(".dist-info")) {
                        removeStalePythonDistInfo(target, wantPep, fname);
                    }
                    deleteTreeNoFollow(dst);
                    moveEntryNoFollow(child, dst);
                } else if (!Files.exists(dst, LinkOption.NOFOLLOW_LINKS)) {
                    moveEntryNoFollow(child, dst);
                }
            }
        }
    }

    private static void rejectPythonStage(Path stageDir) throws IOException {
        try (var stream = Files.list(stageDir)) {
            for (Path child : (Iterable<Path>) stream::iterator) {
                String fname = child.getFileName().toString();
                if (Files.isSymbolicLink(child)) {
                    throw new IOException("refusing symlink in python dependency stage: " + fname);
                }
                if ("sitecustomize.py".equals(fname) || "usercustomize.py".equals(fname) || fname.endsWith(".pth")) {
                    throw new IOException("refusing python startup hook " + fname);
                }
                String module = fname.endsWith(".py") ? fname.substring(0, fname.length() - 3) : fname;
                if (PYTHON_STDLIB.contains(module)) {
                    throw new IOException("refusing python stdlib name " + fname);
                }
            }
        }
    }

    private void rebuildLanguageBucket(String bucket) {
        Path root = config.targetRoot();
        Path current = root.resolve(bucket);
        try {
            Files.createDirectories(root);
            Path fresh = Files.createTempDirectory(root, "." + bucket + "-new-");
            if (!Files.exists(current, LinkOption.NOFOLLOW_LINKS)) {
                Files.move(fresh, current);
                return;
            }
            Path backup = root.resolve("." + bucket + "-old-" + System.nanoTime());
            try {
                Files.move(current, backup, StandardCopyOption.ATOMIC_MOVE);
                Files.move(fresh, current, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(current, backup, StandardCopyOption.REPLACE_EXISTING);
                Files.move(fresh, current, StandardCopyOption.REPLACE_EXISTING);
            }
            deleteTreeNoFollow(backup);
        } catch (IOException e) {
            log.warn("deps: could not rebuild {} bucket: {}", bucket, e.toString());
        }
    }

    private static String languageBucket(String key) {
        if (key == null) {
            return null;
        }
        int sep = key.indexOf('\u0000');
        String lang = sep < 0 ? key : key.substring(0, sep);
        return switch (lang) {
            case "python", "py", "python3" -> "python";
            case "javascript", "js", "node", "nodejs", "typescript", "ts" -> "node";
            default -> null;
        };
    }

    private static boolean matchesPythonPackageEntry(String fileName, String wantPep) {
        if (wantPep == null || wantPep.isEmpty()) {
            return false;
        }
        if (fileName.endsWith(".dist-info")) {
            String base = fileName.substring(0, fileName.length() - ".dist-info".length());
            int dash = base.lastIndexOf('-');
            return dash > 0 && pep503(base.substring(0, dash)).equals(wantPep);
        }
        String stem = fileName.endsWith(".py")
                ? fileName.substring(0, fileName.length() - 3)
                : fileName;
        return pep503(stem).equals(wantPep);
    }

    private static void removeStalePythonDistInfo(Path target, String wantPep, String keepName) throws IOException {
        try (var stream = Files.list(target)) {
            for (Path existing : (Iterable<Path>) stream::iterator) {
                String d = existing.getFileName().toString();
                if (!d.equals(keepName) && d.endsWith(".dist-info") && matchesPythonPackageEntry(d, wantPep)) {
                    deleteTreeNoFollow(existing);
                }
            }
        }
    }

    private static void mergeStagedNode(Path stageDir, Path target, String requestedName) throws IOException {
        Path stagedNm = stageDir.resolve("node_modules");
        if (!Files.isDirectory(stagedNm, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        Path targetNm = target.resolve("node_modules");
        Files.createDirectories(targetNm);
        String wantLower = requestedName == null ? "" : requestedName.trim().toLowerCase(Locale.ROOT);
        try (var stream = Files.list(stagedNm)) {
            for (Path pkg : (Iterable<Path>) stream::iterator) {
                String pname = pkg.getFileName().toString();
                if (".package-lock.json".equals(pname)) {
                    continue;
                }
                if (".bin".equals(pname) && Files.isDirectory(pkg, LinkOption.NOFOLLOW_LINKS)) {
                    Path dstBin = targetNm.resolve(".bin");
                    Files.createDirectories(dstBin);
                    try (var bins = Files.list(pkg)) {
                        for (Path binChild : (Iterable<Path>) bins::iterator) {
                            Path dstChild = dstBin.resolve(binChild.getFileName());
                            if (!Files.exists(dstChild, LinkOption.NOFOLLOW_LINKS)) {
                                moveEntryNoFollow(binChild, dstChild);
                            }
                        }
                    }
                    continue;
                }
                if (pname.startsWith("@") && Files.isDirectory(pkg, LinkOption.NOFOLLOW_LINKS)) {
                    Path dstScope = targetNm.resolve(pname);
                    Files.createDirectories(dstScope);
                    try (var scoped = Files.list(pkg)) {
                        for (Path scopedPkg : (Iterable<Path>) scoped::iterator) {
                            String fullName = (pname + "/" + scopedPkg.getFileName().toString())
                                    .toLowerCase(Locale.ROOT);
                            Path dstScoped = dstScope.resolve(scopedPkg.getFileName());
                            if (fullName.equals(wantLower)) {
                                deleteTreeNoFollow(dstScoped);
                                moveEntryNoFollow(scopedPkg, dstScoped);
                            } else if (!Files.exists(dstScoped, LinkOption.NOFOLLOW_LINKS)) {
                                moveEntryNoFollow(scopedPkg, dstScoped);
                            }
                        }
                    }
                    continue;
                }
                Path dstPkg = targetNm.resolve(pname);
                if (pname.toLowerCase(Locale.ROOT).equals(wantLower)) {
                    deleteTreeNoFollow(dstPkg);
                    moveEntryNoFollow(pkg, dstPkg);
                } else if (!Files.exists(dstPkg, LinkOption.NOFOLLOW_LINKS)) {
                    moveEntryNoFollow(pkg, dstPkg);
                }
            }
        }
    }

    private static void moveEntryNoFollow(Path src, Path dst) throws IOException {
        try {
            Files.move(src, dst, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            copyTreeNoFollow(src, dst);
            deleteTreeNoFollow(src);
        }
    }

    private static void copyTreeNoFollow(Path src, Path dst) throws IOException {
        Files.walkFileTree(src, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) throws IOException {
                Files.createDirectories(dst.resolve(src.relativize(dir)));
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                Path rel = dst.resolve(src.relativize(file));
                if (Files.isSymbolicLink(file)) {
                    Files.createSymbolicLink(rel, Files.readSymbolicLink(file));
                } else {
                    Files.copy(file, rel, LinkOption.NOFOLLOW_LINKS, StandardCopyOption.REPLACE_EXISTING);
                }
                return FileVisitResult.CONTINUE;
            }
        });
    }

    static void deleteTreeNoFollow(Path root) {
        if (root == null || !Files.exists(root, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        try {
            Files.walkFileTree(root, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                    Files.deleteIfExists(file);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult postVisitDirectory(Path dir, IOException exc) throws IOException {
                    Files.deleteIfExists(dir);
                    return FileVisitResult.CONTINUE;
                }
            });
        } catch (IOException e) {
            log.debug("deps: staging cleanup failed path={}: {}", root, e.getMessage());
        }
    }

    /**
     * Recursively grants world read + directory-traverse on the installed dep tree so the non-root
     * sandbox container user (uid 65534) can read the RO-mounted packages. POSIX only — a no-op on
     * Windows (no Podman sandbox there).
     */
    private void ensureWorldReadable(Path target) {
        if (target == null) {
            return;
        }
        String os = System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT);
        if (os.contains("win")) {
            return;
        }
        try {
            CliRunner.Result r = CliRunner.run(
                    List.of("chmod", "-R", "a+rX", target.toString()), Duration.ofSeconds(60));
            if (r != null && !r.ok()) {
                log.debug("deps: chmod a+rX {} exited {} (non-fatal)", target, r.exitCode());
            }
        } catch (Exception e) {
            log.debug("deps: chmod a+rX {} failed (non-fatal): {}", target, e.getMessage());
        }
    }

    /* ------------------------------------------------------------------ */
    /* Pure helpers (unit-tested directly)                                */
    /* ------------------------------------------------------------------ */

    /** {@code name<sep>version} for a pinned install, or bare {@code name} for latest. */
    private static String spec(String name, String version, String sep) {
        return (version == null || version.isEmpty()) ? name : name + sep + version;
    }

    /** Strips a leading {@code ==} convenience prefix and trims; blank means "latest". */
    static String normaliseVersion(String version) {
        if (version == null) {
            return "";
        }
        String v = version.trim();
        if (v.startsWith("==")) {
            v = v.substring(2).trim();
        }
        return v;
    }

    /**
     * Parses pip's {@code Successfully installed name-x.y.z dep-a.b.c} line for the concrete version
     * of {@code name}, tolerant of hyphenated project names (the version is the segment after the
     * LAST hyphen). Returns {@code null} when absent (e.g. a "Requirement already satisfied" re-run).
     */
    static String parseInstalledVersion(String stdout, String name) {
        if (stdout == null || name == null) {
            return null;
        }
        String want = pep503(name);
        for (String line : stdout.split("\\R")) {
            int idx = line.indexOf("Successfully installed");
            if (idx < 0) {
                continue;
            }
            for (String token : line.substring(idx).replace("Successfully installed", "").trim().split("\\s+")) {
                int dash = token.lastIndexOf('-');
                if (dash <= 0 || dash == token.length() - 1) {
                    continue;
                }
                if (pep503(token.substring(0, dash)).equals(want)) {
                    return token.substring(dash + 1);
                }
            }
        }
        return null;
    }

    /** PEP 503 normalisation: lowercase, collapse runs of {@code -_.} to a single {@code -}, drop extras. */
    static String pep503(String name) {
        if (name == null) {
            return "";
        }
        String n = name.trim().toLowerCase(Locale.ROOT);
        int bracket = n.indexOf('[');
        if (bracket >= 0) {
            n = n.substring(0, bracket);
        }
        int slash = n.lastIndexOf('/'); // npm scope
        if (slash >= 0) {
            n = n.substring(slash + 1);
        }
        return n.replaceAll("[-_.]+", "-");
    }

    /** Deterministic fallback digest when no dist-info RECORD is available. */
    static String fallbackDigest(String name, String version) {
        return sha256Hex((pep503(name) + "==" + (version == null ? "" : version)).getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Best-effort content digest + size from the installed {@code *.dist-info/RECORD} (which lists
     * every installed file and its own hash — hashing it is effectively a content digest of the
     * install). Returns {@code null} when the dist-info is not found; never throws.
     */
    private Installed resolveInstalledPython(Path target, String name) {
        try {
            if (target == null || !Files.isDirectory(target)) {
                return null;
            }
            String want = pep503(name);
            try (var stream = Files.list(target)) {
                for (Path p : (Iterable<Path>) stream::iterator) {
                    String dir = p.getFileName().toString();
                    if (!dir.endsWith(".dist-info") || !Files.isDirectory(p)) {
                        continue;
                    }
                    String base = dir.substring(0, dir.length() - ".dist-info".length());
                    int dash = base.lastIndexOf('-');
                    if (dash <= 0) {
                        continue;
                    }
                    if (!pep503(base.substring(0, dash)).equals(want)) {
                        continue;
                    }
                    String version = base.substring(dash + 1);
                    Path record = p.resolve("RECORD");
                    if (Files.isRegularFile(record)) {
                        byte[] bytes = Files.readAllBytes(record);
                        return new Installed(version, sha256Hex(bytes), recordBytes(bytes));
                    }
                    return new Installed(version, fallbackDigest(name, version), null);
                }
            }
        } catch (Exception e) {
            log.debug("deps: dist-info resolve failed name={}: {}", name, e.toString());
        }
        return null;
    }

    /** Sums the size column (3rd CSV field) of a pip RECORD file; null when unparseable. */
    private static Long recordBytes(byte[] record) {
        try {
            long total = 0;
            for (String line : new String(record, StandardCharsets.UTF_8).split("\\R")) {
                String[] cols = line.split(",");
                if (cols.length >= 3 && !cols[2].isBlank()) {
                    try {
                        total += Long.parseLong(cols[2].trim());
                    } catch (NumberFormatException ignore) {
                        // header / non-numeric row
                    }
                }
            }
            return total > 0 ? total : null;
        } catch (Exception e) {
            return null;
        }
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(bytes);
            StringBuilder sb = new StringBuilder("sha256:");
            for (byte b : hash) {
                sb.append(Character.forDigit((b >> 4) & 0xF, 16)).append(Character.forDigit(b & 0xF, 16));
            }
            return sb.toString();
        } catch (Exception e) {
            return "sha256:unknown";
        }
    }

    /** Last {@link #MAX_MESSAGE_CHARS} chars of stderr (or stdout when stderr is empty). */
    private static String tail(String stderr, String stdout) {
        String src = stderr != null && !stderr.isBlank() ? stderr : (stdout == null ? "" : stdout);
        src = src.strip();
        if (src.isEmpty()) {
            return "install failed (no diagnostic output)";
        }
        return src.length() > MAX_MESSAGE_CHARS ? src.substring(src.length() - MAX_MESSAGE_CHARS) : src;
    }

    private static String key(DependencyEntry e) {
        String l = e.language() == null ? "" : e.language().trim().toLowerCase(Locale.ROOT);
        String n = e.name() == null ? "" : e.name().trim();
        String v = normaliseVersion(e.version());
        return l + "\u0000" + n + "\u0000" + v;
    }

    private static ExecutorService defaultExecutor(int maxParallel) {
        ThreadFactory factory = r -> {
            Thread t = new Thread(r, "deps-installer");
            t.setDaemon(true);
            return t;
        };
        return Executors.newFixedThreadPool(Math.max(1, maxParallel), factory);
    }

    @PreDestroy
    void shutdown() {
        executor.shutdownNow();
    }

    /** The interpreter/exec seam so tests drive the state machine without spawning a real process. */
    @FunctionalInterface
    interface InstallRunner {
        CliRunner.Result run(List<String> argv, Duration timeout, Map<String, String> processEnv);
    }

    /** Outcome of running an install container and streaming its stdout archive into {@code stageDir}. */
    record StageRunResult(CliRunner.Result cliResult, boolean archiveChecked, boolean sawArchive,
                          IOException extractError) {
    }

    /** Resolved install metadata (version + content digest + size). */
    record Installed(String version, String digest, Long bytes) {
    }

    /** Installer configuration resolved from {@code sqs.deps.*} (Environment-bound, no extra beans). */
    record DepsConfig(boolean installEnabled, String python, String npm, Path targetRoot,
                      Duration installTimeout, EgressPolicy egress, int maxParallel) {

        static DepsConfig fromEnvironment(Environment env) {
            boolean enabled = env.getProperty("sqs.deps.install.enabled", Boolean.class, true);
            String python = env.getProperty("sqs.deps.python", "python3");
            String npm = env.getProperty("sqs.deps.npm", "npm");
            String root = env.getProperty("sqs.deps.root", "./data/deps");
            // Container-mode installs pull prebuilt wheels so they're fast, but a large tree over a slow
            // link can still run long; default to a generous 30min ceiling (an operator can cancel by
            // removing the row, which force-kills the install container). Still overridable.
            long timeoutMs = env.getProperty("sqs.deps.install-timeout-ms", Long.class, 1_800_000L);
            EgressPolicy egress = EgressPolicy.fromWire(env.getProperty("sqs.deps.egress", "open"));
            int parallel = env.getProperty("sqs.deps.max-parallel", Integer.class, 2);
            return new DepsConfig(enabled, python, npm, Path.of(root),
                    Duration.ofMillis(timeoutMs), egress, parallel);
        }

    }
}
