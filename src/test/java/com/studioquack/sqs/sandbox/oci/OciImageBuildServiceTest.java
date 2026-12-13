package com.studioquack.sqs.sandbox.oci;

import com.studioquack.sqs.sandbox.egress.SandboxNetworkGuard;
import com.studioquack.sqs.sandbox.egress.StubSandboxEgressManager;
import com.studioquack.sqs.sandbox.stateful.FakeOciCli;
import com.studioquack.sqs.sandbox.stateful.OciCli;
import com.studioquack.sqs.sandbox.stateful.OciImageBuildProgressReporter;
import com.studioquack.sqs.sandbox.stateful.OciImageDigestReporter;
import com.studioquack.sqs.sandbox.stateful.StatefulInstanceManager;
import com.studioquack.sqs.sandbox.warmpool.WarmPool;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Argv shape (caps), context cleanup, and dangling-only image retention. */
class OciImageBuildServiceTest {

    @TempDir
    Path tempDir;

    private ExecutorService executor;

    @AfterEach
    void tearDown() {
        if (executor != null) {
            executor.shutdownNow();
        }
    }

    @Test
    void buildArgvMatchesCapsExactly() throws Exception {
        Path ctx = tempDir.resolve("oci-build-abc");
        Files.createDirectories(ctx);
        Files.writeString(ctx.resolve("Containerfile"), "FROM scratch\n");
        Path file = ctx.resolve("Containerfile").toAbsolutePath().normalize();
        List<String> argv = OciImageBuildService.buildArgv("/usr/bin/podman", "sq-local/app:1", ctx);
        assertFalse(argv.stream().anyMatch(a -> a.startsWith("--pids-limit")),
                "podman build rejects --pids-limit; process count is bounded via --ulimit nproc");
        assertEquals(List.of(
                "/usr/bin/podman",
                "build",
                "--pull=never",
                "--memory", OciImageBuildService.BUILD_MEMORY,
                // podman build has no --cpus; CFS period/quota = 2 vCPU.
                "--cpu-period", OciImageBuildService.BUILD_CPU_PERIOD,
                "--cpu-quota", OciImageBuildService.BUILD_CPU_QUOTA,
                "--ulimit", OciImageBuildService.BUILD_FSIZE_ULIMIT,
                "--ulimit", OciImageBuildService.BUILD_NPROC_ULIMIT,
                "--cap-drop=ALL",
                "--cap-add=CAP_CHOWN",
                "--cap-add=CAP_DAC_OVERRIDE",
                "--cap-add=CAP_FOWNER",
                "--cap-add=CAP_FSETID",
                "--cap-add=CAP_KILL",
                "--cap-add=CAP_SETGID",
                "--cap-add=CAP_SETUID",
                "--cap-add=CAP_SETPCAP",
                "--cap-add=CAP_SETFCAP",
                "--cap-add=CAP_SYS_CHROOT",
                "--security-opt=no-new-privileges",
                // Its own network: the build reaches the internet but is not adjacent to a running
                // job or stateful instance, which the default bridge would allow.
                "--network", SandboxNetworks.BUILD,
                // Pinned public resolvers: dependency fetch still resolves PUBLIC hosts, but the
                // bridge gateway's forwarder into the host's internal DNS is unused.
                "--dns", "9.9.9.9",
                "--dns", "1.1.1.1",
                "-f", file.toString(),
                "-t", "sq-local/app:1",
                ctx.toAbsolutePath().normalize().toString()
        ), argv);
    }

    @Test
    void slowPullWithinTheBuildBudgetSucceedsAndReachesTheLog() throws Exception {
        String buildId = "build-slow-pull-1";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM python:3.11-slim\n".getBytes(StandardCharsets.UTF_8));
        executor = Executors.newSingleThreadExecutor();
        FakeOciCli cli = new FakeOciCli();
        Path graph = tempDir.resolve("graph");
        String imageId = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        Path blobDir = graph.resolve("overlay-images").resolve(imageId);
        Files.createDirectories(blobDir);
        Files.writeString(blobDir.resolve("=" + java.util.Base64.getEncoder().encodeToString(
                ("sha256:" + imageId).getBytes(StandardCharsets.US_ASCII))), "{\"config\":{}}");
        cli.responder = argv -> {
            if (argv.contains("exists")) {
                return new OciCli.Result(1, "", "", false);
            }
            if (argv.contains("info")) {
                return new OciCli.Result(0, graph.toString(), "", false);
            }
            if (argv.contains("{{.Id}}")) {
                return new OciCli.Result(0, "sha256:" + imageId, "", false);
            }
            if (argv.contains("inspect")) {
                return new OciCli.Result(0,
                        "[{\"Id\":\"sha256:" + imageId + "\",\"Config\":{\"OnBuild\":null},"
                                + "\"History\":[{\"created_by\":\"CMD [\\\"/bin/sh\\\"]\"}]}]",
                        "", false);
            }
            return new OciCli.Result(0, "sha256:abc", "", false);
        };
        java.util.concurrent.atomic.AtomicReference<java.time.Duration> pullBudget =
                new java.util.concurrent.atomic.AtomicReference<>();
        OciImageBuildService service = new OciImageBuildService(
                cli, store, mock(OciImageBuildProgressReporter.class), mock(OciImageDigestReporter.class), executor,
                (argv, wall, sink) -> {
                    if (argv.contains("pull")) {
                        pullBudget.set(wall);
                        try {
                            sink.onChunk("Copying blob sha256:abc\n");
                        } catch (Exception ignored) {
                            // The assertion below reads the captured log.
                        }
                        try {
                            Thread.sleep(1200);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    return new OciBuildLogStreamer.Outcome(0, false, null);
                });

        OciImageBuildService.SyncBuildResult result =
                service.buildSync("env-1", buildId, "sq-local/lib:1", 90);
        assertTrue(result.success(), () -> result.error() + "\n" + result.log());
        assertNotNull(pullBudget.get());
        assertTrue(pullBudget.get().getSeconds() >= 70, () -> "pull budget " + pullBudget.get());
        assertTrue(pullBudget.get().getSeconds() <= 90, () -> "pull budget " + pullBudget.get());
        assertTrue(result.log().contains("pulling python:3.11-slim"), result.log());
        assertTrue(result.log().contains("Copying blob"), result.log());
    }

    /**
     * Untrusted Containerfile {@code RUN} output echoing crun controller errors must NEVER disable
     * {@code --memory}/{@code --cpu-*} caps or trigger an uncapped retry.
     */
    @Test
    void untrustedBuildOutputCannotDisableCgroupCaps() throws Exception {
        String buildId = "build-untrusted-1";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));
        executor = Executors.newSingleThreadExecutor();
        FakeOciCli cli = new FakeOciCli();
        cli.responder = argv -> new OciCli.Result(0, "sha256:abc", "", false);
        List<List<String>> argvs = new java.util.concurrent.CopyOnWriteArrayList<>();
        OciImageBuildService service = new OciImageBuildService(
                cli, store, mock(OciImageBuildProgressReporter.class), mock(OciImageDigestReporter.class), executor,
                (argv, wall, sink) -> {
                    argvs.add(argv);
                    emit(sink, "[1/3] STEP 7/7: RUN echo spoof\n"
                            + "Error: crun: controller `memory` is not available under /sys/fs/cgroup\n"
                            + "open `memory.max` for writing: No such file or directory\n");
                    return new OciBuildLogStreamer.Outcome(1, false, "controller `memory` is not available");
                });

        OciImageBuildService.SyncBuildResult first = service.buildSync("env-1", buildId, "sq-local/lib:1", 60);
        assertFalse(first.success(), "spoofed build failure must fail without retrying uncapped");
        assertEquals(1, argvs.size(), "must not retry uncapped on untrusted build output");
        assertTrue(argvs.get(0).contains("--memory"), "first build carries --memory");

        OciImageBuildService.SyncBuildResult second = service.buildSync("env-1", buildId, "sq-local/lib:1", 60);
        assertFalse(second.success());
        assertEquals(2, argvs.size());
        assertTrue(argvs.get(1).contains("--memory"), "subsequent builds still carry --memory");
        assertTrue(argvs.get(1).contains("--cpu-quota"), "subsequent builds still carry --cpu-quota");
    }

    /**
     * Rootless WSL / non-delegated cgroup v2 host: when the trusted {@code podman info} controller
     * probe reports missing {@code memory}/{@code cpu} controllers, builds omit cgroup caps while
     * keeping the rlimit {@code fsize} ulimit.
     */
    @Test
    void buildsUncappedWhenTrustedProbeReportsMissingCgroupControllers() throws Exception {
        String buildId = "build-wsl-trusted-1";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));
        executor = Executors.newSingleThreadExecutor();
        FakeOciCli cli = new FakeOciCli();
        cli.responder = argv -> {
            if (argv.contains("info") && argv.stream().anyMatch(a -> a.contains("CgroupControllers"))) {
                return new OciCli.Result(0, "v2|[\"pids\"]\n", "", false);
            }
            return new OciCli.Result(0, "sha256:abc", "", false);
        };
        List<List<String>> argvs = new java.util.concurrent.CopyOnWriteArrayList<>();
        OciImageBuildService service = new OciImageBuildService(
                cli, store, mock(OciImageBuildProgressReporter.class), mock(OciImageDigestReporter.class), executor,
                (argv, wall, sink) -> {
                    argvs.add(argv);
                    return new OciBuildLogStreamer.Outcome(0, false, null);
                });

        OciImageBuildService.SyncBuildResult result = service.buildSync("env-1", buildId, "sq-local/lib:1", 60);
        assertTrue(result.success(), () -> "degraded build should succeed: " + result.error());
        assertEquals(1, argvs.size());
        assertFalse(argvs.get(0).contains("--memory"), "trusted probe drops --memory when undelegated");
        assertFalse(argvs.get(0).contains("--cpu-quota"), "trusted probe drops --cpu-quota when undelegated");
        assertTrue(argvs.get(0).contains("--ulimit"), "the fsize ulimit (rlimit, not cgroup) stays");
    }

    /**
     * Rootless Buildah refuses named networks ("cannot use networks as rootless") even when egress
     * rules are enforced inside the rootless namespace. Rootless builds omit --network while
     * keeping caps and DNS pins.
     */
    @Test
    void rootlessBuilderOmitsTheNamedNetwork() throws Exception {
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile("build-rootless-1", "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));
        executor = Executors.newSingleThreadExecutor();
        FakeOciCli cli = new FakeOciCli();
        cli.responder = argv -> argv.contains("{{.Host.Security.Rootless}}")
                ? new OciCli.Result(0, "true\n", "", false)
                : new OciCli.Result(0, "sha256:abc", "", false);
        List<List<String>> argvs = new java.util.concurrent.CopyOnWriteArrayList<>();
        OciImageBuildService service = new OciImageBuildService(
                cli, store, mock(OciImageBuildProgressReporter.class), mock(OciImageDigestReporter.class), executor,
                (argv, wall, sink) -> {
                    argvs.add(argv);
                    return new OciBuildLogStreamer.Outcome(0, false, null);
                },
                StubSandboxEgressManager.enforced());

        OciImageBuildService.SyncBuildResult result = service.buildSync("env-1", "build-rootless-1", "sq-local/lib:1", 60);
        assertTrue(result.success(), () -> "rootless build should run: " + result.error());
        assertEquals(1, argvs.size());
        assertFalse(argvs.get(0).contains("--network"), "rootless buildah cannot join a named network");
        assertFalse(argvs.get(0).contains(SandboxNetworks.BUILD));
        assertTrue(argvs.get(0).contains("--cap-drop=ALL"));
        assertTrue(argvs.get(0).contains(OciImageBuildService.BUILD_NPROC_ULIMIT));
        assertTrue(argvs.get(0).contains("--dns"));
        assertFalse(argvs.get(0).stream().anyMatch(a -> a.startsWith("--pids-limit")));
        SandboxNetworkGuard.validateBuildNetwork(argvs.get(0), true);
        assertFalse(cli.sawCallContaining(SandboxNetworks.BUILD),
                "rootless build must not ensure sqs-build");
    }

    @Test
    void rootfulBuilderKeepsTheSqsBuildNetwork() throws Exception {
        List<List<String>> argvs = buildOnceWithRootlessAnswer("build-rootful-1", "false\n");
        assertEquals(1, argvs.size());
        assertTrue(argvs.get(0).contains("--network"), "a rootful build stays on its own network");
        assertTrue(argvs.get(0).contains(SandboxNetworks.BUILD));
        SandboxNetworkGuard.validateBuildNetwork(argvs.get(0), false);
    }

    @Test
    void failedRootlessProbeIsNotCached() throws Exception {
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile("build-retry-1", "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));
        executor = Executors.newSingleThreadExecutor();
        AtomicInteger probes = new AtomicInteger();
        FakeOciCli cli = new FakeOciCli();
        cli.responder = argv -> {
            if (argv.contains("{{.Host.Security.Rootless}}")) {
                return probes.incrementAndGet() == 1
                        ? new OciCli.Result(1, "", "socket not ready", false)
                        : new OciCli.Result(0, "true\n", "", false);
            }
            return new OciCli.Result(0, "sha256:abc", "", false);
        };
        List<List<String>> argvs = new java.util.concurrent.CopyOnWriteArrayList<>();
        OciImageBuildService service = new OciImageBuildService(
                cli, store, mock(OciImageBuildProgressReporter.class), mock(OciImageDigestReporter.class), executor,
                (argv, wall, sink) -> {
                    argvs.add(argv);
                    return new OciBuildLogStreamer.Outcome(0, false, null);
                });

        assertTrue(service.buildSync("env-1", "build-retry-1", "sq-local/lib:1", 60).success());
        assertTrue(service.buildSync("env-1", "build-retry-1", "sq-local/lib:1", 60).success());
        assertEquals(2, probes.get(), "failed first probe must not be cached");
        assertTrue(argvs.get(0).contains(SandboxNetworks.BUILD));
        assertFalse(argvs.get(1).contains("--network"), "second build honors rootless=true");
    }

    private List<List<String>> buildOnceWithRootlessAnswer(String buildId, String rootlessStdout) throws Exception {
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));
        executor = Executors.newSingleThreadExecutor();
        FakeOciCli cli = new FakeOciCli();
        cli.responder = argv -> argv.contains("{{.Host.Security.Rootless}}")
                ? new OciCli.Result(0, rootlessStdout, "", false)
                : new OciCli.Result(0, "sha256:abc", "", false);
        List<List<String>> argvs = new java.util.concurrent.CopyOnWriteArrayList<>();
        OciImageBuildService service = new OciImageBuildService(
                cli, store, mock(OciImageBuildProgressReporter.class), mock(OciImageDigestReporter.class), executor,
                (argv, wall, sink) -> {
                    argvs.add(argv);
                    return new OciBuildLogStreamer.Outcome(0, false, null);
                });
        OciImageBuildService.SyncBuildResult result = service.buildSync("env-1", buildId, "sq-local/lib:1", 60);
        assertTrue(result.success(), () -> "build should run: " + result.error());
        return argvs;
    }

    private static void emit(OciBuildLogStreamer.ChunkSink sink, String chunk) {
        try {
            sink.onChunk(chunk);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void ordinaryBuildFailureDoesNotDropTheCaps() throws Exception {
        String buildId = "build-fail-1";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));
        executor = Executors.newSingleThreadExecutor();
        FakeOciCli cli = new FakeOciCli();
        AtomicInteger runs = new AtomicInteger();
        OciImageBuildService service = new OciImageBuildService(
                cli, store, mock(OciImageBuildProgressReporter.class), mock(OciImageDigestReporter.class), executor,
                (argv, wall, sink) -> {
                    runs.incrementAndGet();
                    emit(sink, "[ERROR] COMPILATION ERROR : cannot find symbol\n");
                    return new OciBuildLogStreamer.Outcome(1, false, "exit status 1");
                });

        OciImageBuildService.SyncBuildResult result = service.buildSync("env-1", buildId, "sq-local/app:1", 60);
        assertFalse(result.success());
        assertEquals(1, runs.get(), "a real build error is not retried uncapped");
    }

    @Test
    void deletesContextOnSuccess() throws Exception {
        String buildId = "build-ok-1";
        String ref = "sq-local/ok:1";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        Path written = store.writeFile(buildId, "Dockerfile",
                "FROM scratch\n".getBytes(StandardCharsets.UTF_8));
        assertTrue(Files.isDirectory(written.getParent()));

        CountDownLatch done = new CountDownLatch(1);
        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "oci-build-test-ok");
            t.setDaemon(true);
            return t;
        });
        FakeOciCli cli = new FakeOciCli();
        cli.responder = argv -> {
            if (argv.contains("inspect")) {
                return new OciCli.Result(0, "sha256:deadbeef", "", false);
            }
            return new OciCli.Result(0, "", "", false);
        };
        OciImageBuildProgressReporter progress = mock(OciImageBuildProgressReporter.class);
        OciImageDigestReporter digest = mock(OciImageDigestReporter.class);
        OciImageBuildService service = new OciImageBuildService(
                cli, store, progress, digest, executor,
                (argv, wall, sink) -> {
                    try {
                        return new OciBuildLogStreamer.Outcome(0, false, null);
                    } finally {
                        done.countDown();
                    }
                });

        service.submit(new OciImageBuildService.BuildRequest(
                "env-1", buildId, ref, "demo", OciImageBuildService.DEFAULT_WALL_CLOCK_SECONDS));

        assertTrue(done.await(3, TimeUnit.SECONDS));
        // finally-block delete runs after streamer returns — brief wait for async cleanup.
        verify(digest, timeout(2000)).report(eq("env-1"), eq(ref), eq("sha256:deadbeef"),
                eq("ACTIVE"), isNull(), eq(buildId));
        awaitContextGone(store, buildId, written.getParent());
    }

    @Test
    void refusesBuildWhenEgressUnavailable() throws Exception {
        String buildId = "build-egress-1";
        String ref = "sq-local/egress:1";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));

        CountDownLatch done = new CountDownLatch(1);
        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "oci-build-egress-refuse");
            t.setDaemon(true);
            return t;
        });
        FakeOciCli cli = new FakeOciCli();
        AtomicInteger streamCalls = new AtomicInteger();
        OciImageBuildProgressReporter progress = mock(OciImageBuildProgressReporter.class);
        OciImageDigestReporter digest = mock(OciImageDigestReporter.class);
        OciImageBuildService service = new OciImageBuildService(
                cli, store, progress, digest, executor,
                (argv, wall, sink) -> {
                    streamCalls.incrementAndGet();
                    done.countDown();
                    return new OciBuildLogStreamer.Outcome(0, false, null);
                },
                StubSandboxEgressManager.unavailable("overlay-down"));

        service.submit(new OciImageBuildService.BuildRequest(
                "env-1", buildId, ref, "demo", 60));

        verify(digest, timeout(2000)).report(eq("env-1"), eq(ref), isNull(),
                eq("FAILED"), eq("sandbox egress unavailable: overlay-down"), eq(buildId));
        assertEquals(0, streamCalls.get(), "UNAVAILABLE must not start podman build");
        assertFalse(done.await(200, TimeUnit.MILLISECONDS), "streamer must not run");
    }

    @Test
    void proceedsBuildWhenEgressEnforced() throws Exception {
        String buildId = "build-egress-ok";
        String ref = "sq-local/egress-ok:1";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));

        CountDownLatch done = new CountDownLatch(1);
        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "oci-build-egress-ok");
            t.setDaemon(true);
            return t;
        });
        FakeOciCli cli = new FakeOciCli();
        cli.responder = argv -> {
            if (argv.contains("inspect")) {
                return new OciCli.Result(0, "sha256:deadbeef", "", false);
            }
            return new OciCli.Result(0, "", "", false);
        };
        OciImageBuildProgressReporter progress = mock(OciImageBuildProgressReporter.class);
        OciImageDigestReporter digest = mock(OciImageDigestReporter.class);
        OciImageBuildService service = new OciImageBuildService(
                cli, store, progress, digest, executor,
                (argv, wall, sink) -> {
                    try {
                        return new OciBuildLogStreamer.Outcome(0, false, null);
                    } finally {
                        done.countDown();
                    }
                },
                StubSandboxEgressManager.enforced());

        service.submit(new OciImageBuildService.BuildRequest(
                "env-1", buildId, ref, "demo", 60));

        assertTrue(done.await(3, TimeUnit.SECONDS));
        verify(digest, timeout(2000)).report(eq("env-1"), eq(ref), eq("sha256:deadbeef"),
                eq("ACTIVE"), isNull(), eq(buildId));
    }

    @Test
    void deletesContextOnFailure() throws Exception {
        String buildId = "build-fail-1";
        String ref = "sq-local/fail:1";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        Path written = store.writeFile(buildId, "Dockerfile",
                "FROM scratch\n".getBytes(StandardCharsets.UTF_8));

        CountDownLatch done = new CountDownLatch(1);
        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "oci-build-test-fail");
            t.setDaemon(true);
            return t;
        });
        FakeOciCli cli = new FakeOciCli();
        OciImageBuildProgressReporter progress = mock(OciImageBuildProgressReporter.class);
        OciImageDigestReporter digest = mock(OciImageDigestReporter.class);
        OciImageBuildService service = new OciImageBuildService(
                cli, store, progress, digest, executor,
                (argv, wall, sink) -> {
                    try {
                        return new OciBuildLogStreamer.Outcome(1, false, "STEP failed");
                    } finally {
                        done.countDown();
                    }
                });

        service.submit(new OciImageBuildService.BuildRequest(
                "env-1", buildId, ref, null, 60));

        assertTrue(done.await(3, TimeUnit.SECONDS));
        verify(digest, timeout(2000)).report(eq("env-1"), eq(ref), isNull(),
                eq("FAILED"), eq("STEP failed"), eq(buildId));
        // Failed rebuild must not rmi (tag never left the last working image).
        assertFalse(cli.sawCallContaining("rmi"), "failure must not delete any image");
        awaitContextGone(store, buildId, written.getParent());
    }

    @Test
    void successfulRebuildDeletesSupersededImageId() throws Exception {
        String buildId = "build-rebuild-1";
        String ref = "sq-local/rebuild:1";
        String oldId = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        String newId = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));

        CountDownLatch done = new CountDownLatch(1);
        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "oci-build-test-rebuild");
            t.setDaemon(true);
            return t;
        });
        AtomicInteger inspectSeq = new AtomicInteger();
        FakeOciCli cli = new FakeOciCli();
        cli.responder = argv -> {
            if (isRepoTagsInspect(argv)) {
                // dangling previous id — no remaining tags after this ref moved
                return new OciCli.Result(0, "[]", "", false);
            }
            if (argv.contains("inspect")) {
                // pre-build previous id, then post-build new id
                return inspectSeq.getAndIncrement() == 0
                        ? new OciCli.Result(0, oldId, "", false)
                        : new OciCli.Result(0, newId, "", false);
            }
            return new OciCli.Result(0, "", "", false);
        };
        OciImageDigestReporter digest = mock(OciImageDigestReporter.class);
        OciImageBuildService service = new OciImageBuildService(
                cli, store, mock(OciImageBuildProgressReporter.class), digest, executor,
                (argv, wall, sink) -> {
                    try {
                        return new OciBuildLogStreamer.Outcome(0, false, null);
                    } finally {
                        done.countDown();
                    }
                });

        service.submit(new OciImageBuildService.BuildRequest(
                "env-1", buildId, ref, "demo", 60));

        assertTrue(done.await(3, TimeUnit.SECONDS));
        verify(digest, timeout(2000)).report(eq("env-1"), eq(ref), eq(newId),
                eq("ACTIVE"), isNull(), eq(buildId));
        assertTrue(cli.sawCallContaining("image", "inspect", "{{json .RepoTags}}", oldId),
                "dangling check inspects previous id RepoTags");
        List<String> rmi = awaitRmiCall(cli);
        assertNotNull(rmi, "dangling previous id should be collected");
        assertFalse(rmi.contains("-f"), "cleanup must not force-remove");
        assertTrue(rmi.contains(oldId));
        assertEquals(List.of(cli.cliPath, "rmi", oldId), rmi);
    }

    @Test
    void successfulRebuildKeepsPreviousIdWhenOtherVersionStillTagged() throws Exception {
        String buildId = "build-shared-1";
        String ref = "sq-local/shared:2";
        String otherRef = "sq-local/shared:1";
        String oldId = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        String newId = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));

        CountDownLatch done = new CountDownLatch(1);
        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "oci-build-test-shared-tag");
            t.setDaemon(true);
            return t;
        });
        AtomicInteger inspectSeq = new AtomicInteger();
        FakeOciCli cli = new FakeOciCli();
        cli.responder = argv -> {
            if (isRepoTagsInspect(argv)) {
                return new OciCli.Result(0, "[\"" + otherRef + "\"]", "", false);
            }
            if (argv.contains("inspect")) {
                return inspectSeq.getAndIncrement() == 0
                        ? new OciCli.Result(0, oldId, "", false)
                        : new OciCli.Result(0, newId, "", false);
            }
            return new OciCli.Result(0, "", "", false);
        };
        OciImageDigestReporter digest = mock(OciImageDigestReporter.class);
        OciImageBuildService service = new OciImageBuildService(
                cli, store, mock(OciImageBuildProgressReporter.class), digest, executor,
                (argv, wall, sink) -> {
                    try {
                        return new OciBuildLogStreamer.Outcome(0, false, null);
                    } finally {
                        done.countDown();
                    }
                });

        service.submit(new OciImageBuildService.BuildRequest(
                "env-1", buildId, ref, "demo", 60));

        assertTrue(done.await(3, TimeUnit.SECONDS));
        verify(digest, timeout(2000)).report(eq("env-1"), eq(ref), eq(newId),
                eq("ACTIVE"), isNull(), eq(buildId));
        assertFalse(cli.sawCallContaining("rmi"),
                "previous id still tagged by another version must be retained");
    }

    @Test
    void successfulRebuildSkipsRmiWhenPreviousIdInspectFails() throws Exception {
        String buildId = "build-inspect-fail-1";
        String ref = "sq-local/inspect-fail:2";
        String oldId = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        String newId = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));

        CountDownLatch done = new CountDownLatch(1);
        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "oci-build-test-inspect-fail");
            t.setDaemon(true);
            return t;
        });
        AtomicInteger inspectSeq = new AtomicInteger();
        FakeOciCli cli = new FakeOciCli();
        cli.responder = argv -> {
            if (isRepoTagsInspect(argv)) {
                return new OciCli.Result(1, "", "no such image", false);
            }
            if (argv.contains("inspect")) {
                return inspectSeq.getAndIncrement() == 0
                        ? new OciCli.Result(0, oldId, "", false)
                        : new OciCli.Result(0, newId, "", false);
            }
            return new OciCli.Result(0, "", "", false);
        };
        OciImageDigestReporter digest = mock(OciImageDigestReporter.class);
        OciImageBuildService service = new OciImageBuildService(
                cli, store, mock(OciImageBuildProgressReporter.class), digest, executor,
                (argv, wall, sink) -> {
                    try {
                        return new OciBuildLogStreamer.Outcome(0, false, null);
                    } finally {
                        done.countDown();
                    }
                });

        service.submit(new OciImageBuildService.BuildRequest(
                "env-1", buildId, ref, "demo", 60));

        assertTrue(done.await(3, TimeUnit.SECONDS));
        verify(digest, timeout(2000)).report(eq("env-1"), eq(ref), eq(newId),
                eq("ACTIVE"), isNull(), eq(buildId));
        assertFalse(cli.sawCallContaining("rmi"),
                "inspect failure must skip rmi (fail-safe toward retention)");
    }

    @Test
    void firstBuildDeletesNothing() throws Exception {
        String buildId = "build-first-1";
        String ref = "sq-local/first:1";
        String newId = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));

        CountDownLatch done = new CountDownLatch(1);
        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "oci-build-test-first");
            t.setDaemon(true);
            return t;
        });
        AtomicInteger inspectSeq = new AtomicInteger();
        FakeOciCli cli = new FakeOciCli();
        cli.responder = argv -> {
            if (argv.contains("inspect")) {
                // no previous image → inspect fails pre-build; succeeds post-build
                return inspectSeq.getAndIncrement() == 0
                        ? new OciCli.Result(1, "", "no such image", false)
                        : new OciCli.Result(0, newId, "", false);
            }
            return new OciCli.Result(0, "", "", false);
        };
        OciImageDigestReporter digest = mock(OciImageDigestReporter.class);
        OciImageBuildService service = new OciImageBuildService(
                cli, store, mock(OciImageBuildProgressReporter.class), digest, executor,
                (argv, wall, sink) -> {
                    try {
                        return new OciBuildLogStreamer.Outcome(0, false, null);
                    } finally {
                        done.countDown();
                    }
                });

        service.submit(new OciImageBuildService.BuildRequest(
                "env-1", buildId, ref, null, 60));

        assertTrue(done.await(3, TimeUnit.SECONDS));
        verify(digest, timeout(2000)).report(eq("env-1"), eq(ref), eq(newId),
                eq("ACTIVE"), isNull(), eq(buildId));
        assertFalse(cli.sawCallContaining("rmi"), "first build has no previous image to remove");
    }

    @Test
    void failedBuildNeverCallsRmi() throws Exception {
        String buildId = "build-fail-rmi-1";
        String ref = "sq-local/fail-rmi:1";
        String oldId = "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));

        CountDownLatch done = new CountDownLatch(1);
        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "oci-build-test-fail-rmi");
            t.setDaemon(true);
            return t;
        });
        FakeOciCli cli = new FakeOciCli();
        cli.responder = argv -> {
            if (argv.contains("inspect")) {
                return new OciCli.Result(0, oldId, "", false);
            }
            return new OciCli.Result(0, "", "", false);
        };
        OciImageDigestReporter digest = mock(OciImageDigestReporter.class);
        OciImageBuildService service = new OciImageBuildService(
                cli, store, mock(OciImageBuildProgressReporter.class), digest, executor,
                (argv, wall, sink) -> {
                    try {
                        return new OciBuildLogStreamer.Outcome(1, false, "STEP failed");
                    } finally {
                        done.countDown();
                    }
                });

        service.submit(new OciImageBuildService.BuildRequest(
                "env-1", buildId, ref, null, 60));

        assertTrue(done.await(3, TimeUnit.SECONDS));
        verify(digest, timeout(2000)).report(eq("env-1"), eq(ref), isNull(),
                eq("FAILED"), eq("STEP failed"), eq(buildId));
        assertFalse(cli.sawCallContaining("rmi"), "failed build must never call rmi");
    }

    @Test
    void rmiInUseStillReportsSuccess() throws Exception {
        String buildId = "build-rmi-busy-1";
        String ref = "sq-local/busy:1";
        String oldId = "sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
        String newId = "sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));

        CountDownLatch done = new CountDownLatch(1);
        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "oci-build-test-rmi-busy");
            t.setDaemon(true);
            return t;
        });
        AtomicInteger inspectSeq = new AtomicInteger();
        FakeOciCli cli = new FakeOciCli();
        cli.responder = argv -> {
            if (isRepoTagsInspect(argv)) {
                return new OciCli.Result(0, "[]", "", false);
            }
            if (argv.contains("inspect")) {
                return inspectSeq.getAndIncrement() == 0
                        ? new OciCli.Result(0, oldId, "", false)
                        : new OciCli.Result(0, newId, "", false);
            }
            if (argv.contains("rmi")) {
                // running stateful instance still holds the prior image
                return new OciCli.Result(125, "", "image is in use by a container", false);
            }
            return new OciCli.Result(0, "", "", false);
        };
        OciImageDigestReporter digest = mock(OciImageDigestReporter.class);
        OciImageBuildService service = new OciImageBuildService(
                cli, store, mock(OciImageBuildProgressReporter.class), digest, executor,
                (argv, wall, sink) -> {
                    try {
                        return new OciBuildLogStreamer.Outcome(0, false, null);
                    } finally {
                        done.countDown();
                    }
                });

        service.submit(new OciImageBuildService.BuildRequest(
                "env-1", buildId, ref, null, 60));

        assertTrue(done.await(3, TimeUnit.SECONDS));
        // cleanup refusal must not flip the build to FAILED
        verify(digest, timeout(2000)).report(eq("env-1"), eq(ref), eq(newId),
                eq("ACTIVE"), isNull(), eq(buildId));
        assertNotNull(awaitRmiCall(cli));
    }

    @Test
    void identicalImageIdDeletesNothing() throws Exception {
        String buildId = "build-noop-1";
        String ref = "sq-local/noop:1";
        String sameId = "sha256:1111111111111111111111111111111111111111111111111111111111111111";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));

        CountDownLatch done = new CountDownLatch(1);
        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "oci-build-test-noop");
            t.setDaemon(true);
            return t;
        });
        FakeOciCli cli = new FakeOciCli();
        cli.responder = argv -> {
            if (argv.contains("inspect")) {
                return new OciCli.Result(0, sameId, "", false);
            }
            return new OciCli.Result(0, "", "", false);
        };
        OciImageDigestReporter digest = mock(OciImageDigestReporter.class);
        OciImageBuildService service = new OciImageBuildService(
                cli, store, mock(OciImageBuildProgressReporter.class), digest, executor,
                (argv, wall, sink) -> {
                    try {
                        return new OciBuildLogStreamer.Outcome(0, false, null);
                    } finally {
                        done.countDown();
                    }
                });

        service.submit(new OciImageBuildService.BuildRequest(
                "env-1", buildId, ref, null, 60));

        assertTrue(done.await(3, TimeUnit.SECONDS));
        verify(digest, timeout(2000)).report(eq("env-1"), eq(ref), eq(sameId),
                eq("ACTIVE"), isNull(), eq(buildId));
        assertFalse(cli.sawCallContaining("rmi"), "identical id is a no-op for cleanup");
    }

    @Test
    void buildSyncArgvStillPassesNetworkGuard() throws Exception {
        String buildId = "sync-argv-1";
        String ref = "sq-local/sync-argv:1";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));

        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "oci-build-sync-argv");
            t.setDaemon(true);
            return t;
        });
        FakeOciCli cli = new FakeOciCli();
        AtomicReference<List<String>> captured = new AtomicReference<>();
        OciImageBuildProgressReporter progress = mock(OciImageBuildProgressReporter.class);
        OciImageDigestReporter digest = mock(OciImageDigestReporter.class);
        OciImageBuildService service = new OciImageBuildService(
                cli, store, progress, digest, executor,
                (argv, wall, sink) -> {
                    captured.set(argv);
                    return new OciBuildLogStreamer.Outcome(0, false, null);
                });

        OciImageBuildService.SyncBuildResult result = service.buildSync("env-1", buildId, ref, 60);

        assertTrue(result.success());
        List<String> argv = captured.get();
        assertNotNull(argv, "buildSync must pass argv to the streamer");
        assertTrue(argv.contains("--network"));
        assertTrue(argv.contains(SandboxNetworks.BUILD));
        assertTrue(argv.contains("--memory"));
        assertTrue(argv.contains(OciImageBuildService.BUILD_MEMORY));
        assertTrue(argv.contains("--cpu-period"));
        assertTrue(argv.contains(OciImageBuildService.BUILD_CPU_PERIOD));
        assertTrue(argv.contains("--cpu-quota"));
        assertTrue(argv.contains(OciImageBuildService.BUILD_CPU_QUOTA));
        assertTrue(argv.contains("--ulimit"));
        assertTrue(argv.contains("--dns"));
        SandboxNetworkGuard.validateBuildNetwork(argv);
    }

    @Test
    void buildSyncOnDegradedHostWithoutOptOutIsRefused() throws Exception {
        // A build pulls from the network; on a host that cannot enforce egress and has not opted
        // out, it is refused before any CLI call.
        String buildId = "sync-degraded-refused-1";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));
        executor = Executors.newSingleThreadExecutor();
        FakeOciCli cli = new FakeOciCli();
        OciImageBuildService service = new OciImageBuildService(
                cli, store, mock(OciImageBuildProgressReporter.class),
                mock(OciImageDigestReporter.class), executor,
                (argv, wall, sink) -> new OciBuildLogStreamer.Outcome(0, false, null),
                StubSandboxEgressManager.degraded());

        OciImageBuildService.SyncBuildResult result =
                service.buildSync("env-1", buildId, "sq-local/sync-degraded-refused:1", 60);

        assertFalse(result.success());
        assertTrue(result.error().contains("not enforced on this host"),
                "expected D-06 refusal; got: " + result.error());
        assertFalse(cli.sawCallContaining("build"), "no build CLI call on a refused host");
    }

    @Test
    void buildSyncOnDegradedOptOutHostOmitsNetworkAndSkipsEnsure() throws Exception {
        // DEGRADED with operator opt-out (rootless podman machine on a dev laptop): buildah cannot
        // join a named network, so the build must ride the implicit default bridge — no network
        // token, no sqs-build ensure calls — while keeping the caps and DNS pins.
        String buildId = "sync-degraded-1";
        String ref = "sq-local/sync-degraded:1";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));

        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "oci-build-sync-degraded");
            t.setDaemon(true);
            return t;
        });
        FakeOciCli cli = new FakeOciCli();
        AtomicReference<List<String>> captured = new AtomicReference<>();
        OciImageBuildService service = new OciImageBuildService(
                cli, store, mock(OciImageBuildProgressReporter.class),
                mock(OciImageDigestReporter.class), executor,
                (argv, wall, sink) -> {
                    captured.set(argv);
                    return new OciBuildLogStreamer.Outcome(0, false, null);
                },
                StubSandboxEgressManager.degradedOptOut());

        OciImageBuildService.SyncBuildResult result = service.buildSync("env-1", buildId, ref, 60);

        assertTrue(result.success());
        List<String> argv = captured.get();
        assertNotNull(argv, "buildSync must pass argv to the streamer");
        assertFalse(argv.contains("--network"), "degraded build must not name a network");
        assertFalse(argv.contains("--net"), "degraded build must not use the --net alias");
        assertTrue(argv.stream().noneMatch(t -> t.startsWith("--network=") || t.startsWith("--net=")),
                "degraded build must not carry =-form network flags");
        assertTrue(argv.contains("--memory"));
        assertTrue(argv.contains("--dns"), "DNS pins stay on the default bridge");
        SandboxNetworkGuard.validateBuildNetwork(argv, true);
        assertFalse(cli.sawCallContaining(SandboxNetworks.BUILD),
                "degraded build must not ensure/inspect sqs-build");
    }

    @Test
    void buildSyncSuccessDoesNotCallReportersAndLeavesContext() throws Exception {
        String buildId = "sync-ok-1";
        String ref = "sq-local/sync-ok:1";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));

        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "oci-build-sync-ok");
            t.setDaemon(true);
            return t;
        });
        FakeOciCli cli = new FakeOciCli();
        OciImageBuildProgressReporter progress = mock(OciImageBuildProgressReporter.class);
        OciImageDigestReporter digest = mock(OciImageDigestReporter.class);
        OciImageBuildService service = new OciImageBuildService(
                cli, store, progress, digest, executor,
                (argv, wall, sink) -> {
                    try {
                        sink.onChunk("STEP ok");
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                    return new OciBuildLogStreamer.Outcome(0, false, null);
                });

        OciImageBuildService.SyncBuildResult result = service.buildSync("env-1", buildId, ref, 60);

        assertTrue(result.success());
        assertTrue(result.log().contains("STEP ok"));
        assertEquals("", result.error());
        verifyNoInteractions(progress, digest);
        assertTrue(store.contextExists(buildId), "sync path must leave context for the caller");
        assertFalse(cli.sawCallContaining("rmi"), "sync path must not rmi superseded images");
    }

    @Test
    void buildSyncFailureDoesNotCallReporters() throws Exception {
        String buildId = "sync-fail-1";
        String ref = "sq-local/sync-fail:1";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));

        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "oci-build-sync-fail");
            t.setDaemon(true);
            return t;
        });
        FakeOciCli cli = new FakeOciCli();
        OciImageBuildProgressReporter progress = mock(OciImageBuildProgressReporter.class);
        OciImageDigestReporter digest = mock(OciImageDigestReporter.class);
        OciImageBuildService service = new OciImageBuildService(
                cli, store, progress, digest, executor,
                (argv, wall, sink) -> new OciBuildLogStreamer.Outcome(1, false, "STEP failed"));

        OciImageBuildService.SyncBuildResult result = service.buildSync("env-1", buildId, ref, 60);

        assertFalse(result.success());
        assertTrue(result.error().contains("STEP failed"), result.error());
        verifyNoInteractions(progress, digest);
        assertTrue(store.contextExists(buildId), "failure must not delete context");
    }

    @Test
    void buildSyncTimeout() throws Exception {
        String buildId = "sync-timeout-1";
        String ref = "sq-local/sync-timeout:1";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));

        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "oci-build-sync-timeout");
            t.setDaemon(true);
            return t;
        });
        FakeOciCli cli = new FakeOciCli();
        OciImageBuildProgressReporter progress = mock(OciImageBuildProgressReporter.class);
        OciImageDigestReporter digest = mock(OciImageDigestReporter.class);
        OciImageBuildService service = new OciImageBuildService(
                cli, store, progress, digest, executor,
                (argv, wall, sink) -> new OciBuildLogStreamer.Outcome(-1, true, null));

        OciImageBuildService.SyncBuildResult result = service.buildSync("env-1", buildId, ref, 60);

        assertFalse(result.success());
        assertTrue(result.error().toLowerCase().contains("timed out"), result.error());
        verifyNoInteractions(progress, digest);
        assertTrue(store.contextExists(buildId), "timeout must not delete context");
    }

    @Test
    void successfulRebuildRecyclesThenDeletesSupersededImage() throws Exception {
        String buildId = "build-recycle-1";
        String ref = "sq-local/recycle:1";
        String oldId = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        String newId = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));

        CountDownLatch done = new CountDownLatch(1);
        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "oci-build-test-recycle");
            t.setDaemon(true);
            return t;
        });
        AtomicInteger inspectSeq = new AtomicInteger();
        FakeOciCli cli = new FakeOciCli();
        cli.responder = argv -> {
            if (isRepoTagsInspect(argv)) {
                return new OciCli.Result(0, "[]", "", false);
            }
            if (argv.contains("inspect")) {
                return inspectSeq.getAndIncrement() == 0
                        ? new OciCli.Result(0, oldId, "", false)
                        : new OciCli.Result(0, newId, "", false);
            }
            return new OciCli.Result(0, "", "", false);
        };
        OciImageDigestReporter digest = mock(OciImageDigestReporter.class);
        StatefulInstanceManager sim = mock(StatefulInstanceManager.class);
        WarmPool pool = mock(WarmPool.class);
        when(sim.recycleForImage(any(), any())).thenReturn(
                new StatefulInstanceManager.RecycleResult(true, "inst_x", "RUNNING", null));
        when(pool.invalidateImage(any())).thenReturn(2);
        OciImageBuildService service = new OciImageBuildService(
                cli, store, mock(OciImageBuildProgressReporter.class), digest, executor,
                (argv, wall, sink) -> {
                    try {
                        return new OciBuildLogStreamer.Outcome(0, false, null);
                    } finally {
                        done.countDown();
                    }
                },
                null, null, sim, pool);

        service.submit(new OciImageBuildService.BuildRequest(
                "env-1", buildId, ref, "demo", 60));

        assertTrue(done.await(3, TimeUnit.SECONDS));
        verify(digest, timeout(2000)).report(eq("env-1"), eq(ref), eq(newId),
                eq("ACTIVE"), isNull(), eq(buildId));
        verify(sim).recycleForImage("env-1", ref);
        verify(pool).invalidateImage(ref);
        List<String> rmi = awaitRmiCall(cli);
        assertNotNull(rmi, "successful rebuild should rmi superseded id after recycle");
        assertTrue(rmi.contains(oldId));
    }

    @Test
    void recycleThrowDoesNotFailSuccessfulBuild() throws Exception {
        String buildId = "build-recycle-boom-1";
        String ref = "sq-local/recycle-boom:1";
        String oldId = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        String newId = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));

        CountDownLatch done = new CountDownLatch(1);
        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "oci-build-test-recycle-boom");
            t.setDaemon(true);
            return t;
        });
        AtomicInteger inspectSeq = new AtomicInteger();
        FakeOciCli cli = new FakeOciCli();
        cli.responder = argv -> {
            if (isRepoTagsInspect(argv)) {
                return new OciCli.Result(0, "[]", "", false);
            }
            if (argv.contains("inspect")) {
                return inspectSeq.getAndIncrement() == 0
                        ? new OciCli.Result(0, oldId, "", false)
                        : new OciCli.Result(0, newId, "", false);
            }
            return new OciCli.Result(0, "", "", false);
        };
        OciImageDigestReporter digest = mock(OciImageDigestReporter.class);
        StatefulInstanceManager sim = mock(StatefulInstanceManager.class);
        WarmPool pool = mock(WarmPool.class);
        when(sim.recycleForImage(any(), any())).thenThrow(new RuntimeException("boom"));
        when(pool.invalidateImage(any())).thenThrow(new RuntimeException("boom"));
        OciImageBuildService service = new OciImageBuildService(
                cli, store, mock(OciImageBuildProgressReporter.class), digest, executor,
                (argv, wall, sink) -> {
                    try {
                        return new OciBuildLogStreamer.Outcome(0, false, null);
                    } finally {
                        done.countDown();
                    }
                },
                null, null, sim, pool);

        service.submit(new OciImageBuildService.BuildRequest(
                "env-1", buildId, ref, "demo", 60));

        assertTrue(done.await(3, TimeUnit.SECONDS));
        verify(digest, timeout(2000)).report(eq("env-1"), eq(ref), eq(newId),
                eq("ACTIVE"), isNull(), eq(buildId));
        verify(digest, never()).report(eq("env-1"), eq(ref), isNull(),
                eq("FAILED"), any(), eq(buildId));
    }

    @Test
    void failedAsyncBuildDoesNotRecycle() throws Exception {
        String buildId = "build-fail-recycle-1";
        String ref = "sq-local/fail-recycle:1";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));

        CountDownLatch done = new CountDownLatch(1);
        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "oci-build-test-fail-recycle");
            t.setDaemon(true);
            return t;
        });
        FakeOciCli cli = new FakeOciCli();
        OciImageDigestReporter digest = mock(OciImageDigestReporter.class);
        StatefulInstanceManager sim = mock(StatefulInstanceManager.class);
        WarmPool pool = mock(WarmPool.class);
        OciImageBuildService service = new OciImageBuildService(
                cli, store, mock(OciImageBuildProgressReporter.class), digest, executor,
                (argv, wall, sink) -> {
                    try {
                        return new OciBuildLogStreamer.Outcome(1, false, "STEP failed");
                    } finally {
                        done.countDown();
                    }
                },
                null, null, sim, pool);

        service.submit(new OciImageBuildService.BuildRequest(
                "env-1", buildId, ref, null, 60));

        assertTrue(done.await(3, TimeUnit.SECONDS));
        verify(digest, timeout(2000)).report(eq("env-1"), eq(ref), isNull(),
                eq("FAILED"), eq("STEP failed"), eq(buildId));
        verify(sim, never()).recycleForImage(any(), any());
        verify(pool, never()).invalidateImage(any());
    }

    @Test
    void buildSyncSuccessRecyclesAndInvalidates() throws Exception {
        String buildId = "sync-recycle-1";
        String ref = "sq-local/sync-recycle:1";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(buildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));

        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "oci-build-sync-recycle");
            t.setDaemon(true);
            return t;
        });
        FakeOciCli cli = new FakeOciCli();
        OciImageBuildProgressReporter progress = mock(OciImageBuildProgressReporter.class);
        OciImageDigestReporter digest = mock(OciImageDigestReporter.class);
        StatefulInstanceManager sim = mock(StatefulInstanceManager.class);
        WarmPool pool = mock(WarmPool.class);
        when(sim.recycleForImage(any(), any())).thenReturn(
                new StatefulInstanceManager.RecycleResult(true, "inst_x", "RUNNING", null));
        when(pool.invalidateImage(any())).thenReturn(2);
        OciImageBuildService service = new OciImageBuildService(
                cli, store, progress, digest, executor,
                (argv, wall, sink) -> new OciBuildLogStreamer.Outcome(0, false, null),
                null, null, sim, pool);

        OciImageBuildService.SyncBuildResult result = service.buildSync("env-1", buildId, ref, 60);

        assertTrue(result.success());
        assertEquals("", result.error());
        verify(sim).recycleForImage("env-1", ref);
        verify(pool).invalidateImage(ref);
        verifyNoInteractions(progress, digest);
    }

    @Test
    void buildSyncCancelsBlockedFutureOnLatchTimeoutAndIsolatesFromUserPool() throws Exception {
        String userBuildId = "user-hold-1";
        String syncBuildId = "sync-run-1";
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        store.writeFile(userBuildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));
        store.writeFile(syncBuildId, "Dockerfile", "FROM scratch\n".getBytes(StandardCharsets.UTF_8));

        ExecutorService userPool = Executors.newSingleThreadExecutor();
        ExecutorService syncPool = Executors.newSingleThreadExecutor();
        try {
            CountDownLatch userEntered = new CountDownLatch(1);
            CountDownLatch releaseUser = new CountDownLatch(1);
            CountDownLatch syncInterrupted = new CountDownLatch(1);
            FakeOciCli cli = new FakeOciCli();
            OciImageBuildService service = new OciImageBuildService(
                    cli, store, mock(OciImageBuildProgressReporter.class),
                    mock(OciImageDigestReporter.class), userPool, syncPool,
                    (argv, wall, sink) -> {
                        if (argv.contains("sq-local/user:1")) {
                            userEntered.countDown();
                            try {
                                releaseUser.await(5, TimeUnit.SECONDS);
                            } catch (InterruptedException ie) {
                                Thread.currentThread().interrupt();
                            }
                            return new OciBuildLogStreamer.Outcome(0, false, null);
                        }
                        if (argv.contains("sq-local/hang:1")) {
                            try {
                                Thread.sleep(10_000L);
                            } catch (InterruptedException ie) {
                                syncInterrupted.countDown();
                                Thread.currentThread().interrupt();
                            }
                            return new OciBuildLogStreamer.Outcome(-1, true, null);
                        }
                        return new OciBuildLogStreamer.Outcome(0, false, null);
                    }, null, null, null, null);

            // Park the single-thread user executor, then verify buildSync still runs immediately on syncPool.
            service.submit(new OciImageBuildService.BuildRequest("env-1", userBuildId, "sq-local/user:1", "u", 60));
            assertTrue(userEntered.await(2, TimeUnit.SECONDS));

            OciImageBuildService.SyncBuildResult fastSync =
                    service.buildSync("env-1", syncBuildId, "sq-local/builtin:1", 10);
            assertTrue(fastSync.success(), "buildSync must not be starved by user builds");

            // Now verify latch timeout cancels the future and interrupts the stuck streamer thread.
            OciImageBuildService.SyncBuildResult timedOut =
                    service.buildSync("env-1", syncBuildId, "sq-local/hang:1", 1);
            assertFalse(timedOut.success());
            assertTrue(syncInterrupted.await(2, TimeUnit.SECONDS),
                    "latch timeout must call future.cancel(true) to interrupt stuck streamer");
            releaseUser.countDown();
        } finally {
            userPool.shutdownNow();
            syncPool.shutdownNow();
        }
    }

    @Test
    void rejectsFlagRefsAndUsesDoubleDashOnInspect() {
        OciBuildContextStore store = new OciBuildContextStore(tempDir);
        executor = Executors.newSingleThreadExecutor();
        FakeOciCli cli = new FakeOciCli();
        cli.responder = argv -> new OciCli.Result(0, "", "", false);
        OciImageBuildService service = new OciImageBuildService(
                cli, store, mock(OciImageBuildProgressReporter.class),
                mock(OciImageDigestReporter.class), executor,
                (argv, wall, sink) -> new OciBuildLogStreamer.Outcome(0, false, null));

        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> service.buildSync("env-1", "b1", "--all", 60));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> service.resolveImageId("--format={{.Id}}"));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> service.inspectDigest("--tls-verify=false"));

        service.inspectDigest("sq-local/ok:1");
        assertTrue(cli.calls.stream().allMatch(argv -> {
            int dashDash = argv.indexOf("--");
            return dashDash >= 0 && dashDash == argv.size() - 2 && "sq-local/ok:1".equals(argv.get(argv.size() - 1));
        }), "podman image inspect must place '--' immediately before <ref>: " + cli.calls);
    }

    private static void awaitContextGone(OciBuildContextStore store, String buildId, Path dir)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (System.nanoTime() < deadline) {
            if (!store.contextExists(buildId) && !Files.exists(dir)) {
                return;
            }
            Thread.sleep(20);
        }
        assertFalse(store.contextExists(buildId), "contextExists should be false after cleanup");
        assertFalse(Files.exists(dir), "context directory should be deleted");
    }

    private static boolean isRepoTagsInspect(List<String> argv) {
        return argv.contains("inspect")
                && argv.stream().anyMatch(a -> a != null && a.contains("RepoTags"));
    }

    /** Wait briefly for async cleanup to record an {@code rmi} call. */
    private static List<String> awaitRmiCall(FakeOciCli cli) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (System.nanoTime() < deadline) {
            List<String> rmi = cli.calls.stream()
                    .filter(a -> a.contains("rmi"))
                    .findFirst()
                    .orElse(null);
            if (rmi != null) {
                return rmi;
            }
            Thread.sleep(20);
        }
        return cli.calls.stream().filter(a -> a.contains("rmi")).findFirst().orElse(null);
    }
}
