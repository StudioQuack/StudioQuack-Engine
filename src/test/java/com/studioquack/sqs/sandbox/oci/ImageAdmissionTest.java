package com.studioquack.sqs.sandbox.oci;

import com.studioquack.sqs.config.HostAllowlists;
import com.studioquack.sqs.sandbox.SandboxLanguage;
import com.studioquack.sqs.sandbox.stateful.OciCli;
import com.studioquack.sqs.sandbox.stateful.StatefulRunArgs;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ImageAdmissionTest {

    @AfterEach
    void clearAllowlist() {
        HostAllowlists.clearForTests();
        ImageAdmission.clearCheckedImagesForTests();
    }

    @Test
    void localTransportIsRefusedAndScratchIsNotARegistryImage() {
        assertThrows(IllegalArgumentException.class, () -> ImageAdmission.admit("oci-archive:./img.tar"));
        assertEquals("scratch", ImageAdmission.admit("scratch"));
        assertFalse(ImageAdmission.pullPermitted("scratch"));
    }

    @Test
    void emptyAllowListPermitsARegistryPullButNotAnEngineLocalName() {
        HostAllowlists.clearForTests();
        assertTrue(ImageAdmission.pullPermitted("python:3.11-slim"));
        assertFalse(ImageAdmission.pullPermitted("sq-local/sq-builtin-node-library:1.0.0"));
        assertFalse(ImageAdmission.pullPermitted("localhost/sq-docling-serve-asr:1"));
        assertTrue(ImageAdmission.pullPermitted("localhost:5000/app:1"));
    }

    @Test
    void configuredAllowListRefusesAMissingForeignRegistryAndSkipsEngineLocalNames() {
        HostAllowlists.setForTests("", "quay.io");
        assertFalse(ImageAdmission.pullPermitted("python:3.11-slim"));
        assertTrue(ImageAdmission.pullPermitted("quay.io/org/app:1"));
        assertFalse(ImageAdmission.pullPermitted("sq-local/sq-builtin-node-library:1.0.0"));

        List<List<String>> calls = new ArrayList<>();
        OciCli cli = recording(calls, 1, "[]");
        assertThrows(IllegalArgumentException.class,
                () -> ImageAdmission.ensureLocal(cli, "python:3.11-slim", Duration.ofSeconds(1)));
        assertTrue(calls.stream().noneMatch(argv -> argv.contains("pull")));

        calls.clear();
        assertThrows(IllegalArgumentException.class,
                () -> ImageAdmission.ensureLocal(cli, "sq-local/app:1", Duration.ofSeconds(1)));
        assertTrue(calls.stream().noneMatch(argv -> argv.contains("pull")));
    }

    @Test
    void presentImageIsNotPulled() {
        List<List<String>> calls = new ArrayList<>();
        OciCli cli = recording(calls, 0, "[]");
        ImageAdmission.ensureLocal(cli, "python:3.11-slim", Duration.ofSeconds(1));
        assertTrue(calls.stream().noneMatch(argv -> argv.contains("pull")));
    }

    @Test
    void onBuildConfigIsRefusedWhenNonEmpty() throws Exception {
        assertFalse(ImageAdmission.hasOnBuild(null));
        assertFalse(ImageAdmission.hasOnBuild("null"));
        assertFalse(ImageAdmission.hasOnBuild("[]"));
        assertTrue(ImageAdmission.hasOnBuild("[\"RUN echo hi\"]"));
        assertThrows(IllegalStateException.class, () -> ImageAdmission.hasOnBuild("not-json"));
        assertFalse(ImageAdmission.hasOnBuild(captured("alpine-config.json")));
        assertTrue(ImageAdmission.hasOnBuild(captured("honest-onbuild-config.json")));
        assertTrue(ImageAdmission.hasOnBuild(captured("hidden-history-config.json")));
        assertTrue(ImageAdmission.hasOnBuild(captured("hidden-oci-config.json")));
        assertFalse(ImageAdmission.hasOnBuild(captured("alpine-config-4.9.3.json")));
        assertTrue(ImageAdmission.hasOnBuild(captured("honest-onbuild-config-4.9.3.json")));
        assertTrue(ImageAdmission.hasOnBuild(captured("hidden-history-config-4.9.3.json")));
        assertTrue(ImageAdmission.hasOnBuild(captured("hidden-oci-config-4.9.3.json")));

        Path root = Files.createTempDirectory("sq-onbuild");
        String id = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        plant(root, id, captured("honest-onbuild-config.json"));
        List<List<String>> calls = new ArrayList<>();
        OciCli cli = storeCli(calls, root, id, 0);
        IllegalStateException refused = assertThrows(IllegalStateException.class,
                () -> ImageAdmission.refuseOnBuild(cli, "python:3.11-slim", Duration.ofSeconds(5)));
        assertTrue(refused.getMessage().contains("ONBUILD"));
        assertTrue(refused.getMessage().contains("python:3.11-slim"));
        Files.walk(root).sorted(java.util.Comparator.reverseOrder()).forEach(p -> {
            try {
                Files.deleteIfExists(p);
            } catch (IOException ignored) {
                // The assertion below does not need the temp tree.
            }
        });
        IllegalStateException again = assertThrows(IllegalStateException.class,
                () -> ImageAdmission.refuseOnBuild(cli, "python:3.11-slim", Duration.ofSeconds(5)));
        assertTrue(again.getMessage().contains("ONBUILD"));
        assertTrue(calls.stream().filter(argv -> argv.contains("info")).count() == 1);
    }

    @Test
    void temurinPassesWhenTheLocalImageStoreIsNotOnThisHost() throws Exception {
        String image = "docker.io/library/eclipse-temurin:21-jdk-jammy";
        String id = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        Path parent = Files.createTempDirectory("sq-remote-store");
        String absent = parent.resolve("graph-root").toString();
        List<List<String>> calls = new ArrayList<>();
        try {
            OciCli cli = inspectCli(calls, cleanInspect(id), absent);
            ImageAdmission.refuseOnBuild(cli, image, Duration.ofSeconds(5));
            assertTrue(calls.stream().anyMatch(argv -> argv.contains("inspect")
                    && argv.contains(image)
                    && argv.stream().noneMatch(part -> part.contains("{{"))));
            assertTrue(calls.stream().anyMatch(argv -> argv.contains("info")));
            assertTrue(calls.stream().noneMatch(argv -> argv.stream().anyMatch(part -> part.contains("docker://"))));

            calls.clear();
            ImageAdmission.clearCheckedImagesForTests();
            OciCli infoFails = inspectCli(calls, cleanInspect(id), absent);
            ((RecordingCli) infoFails).infoExit = 125;
            ImageAdmission.refuseOnBuild(infoFails, image, Duration.ofSeconds(5));
        } finally {
            deleteTree(parent);
        }
    }

    @Test
    void inspectOnBuildOrHistoryOnBuildIsRefused() throws Exception {
        Path parent = Files.createTempDirectory("sq-remote-store");
        String absent = parent.resolve("graph-root").toString();
        String configId = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        String historyId = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
        String lowerId = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
        try {
            OciCli config = inspectCli(new ArrayList<>(),
                    inspectDocument(configId, "[\"RUN echo TRIGGERED\"]", "CMD [\"/bin/sh\"]"), absent);
            IllegalStateException fromConfig = assertThrows(IllegalStateException.class,
                    () -> ImageAdmission.refuseOnBuild(config, "example.com/onbuild:1", Duration.ofSeconds(5)));
            assertTrue(fromConfig.getMessage().contains("carries ONBUILD instructions"));

            ImageAdmission.clearCheckedImagesForTests();
            OciCli history = inspectCli(new ArrayList<>(),
                    inspectDocument(historyId, "null", "/bin/sh -c #(nop)  ONBUILD RUN echo hi"), absent);
            IllegalStateException fromHistory = assertThrows(IllegalStateException.class,
                    () -> ImageAdmission.refuseOnBuild(history, "example.com/history:1", Duration.ofSeconds(5)));
            assertTrue(fromHistory.getMessage().contains("carries ONBUILD instructions"));

            ImageAdmission.clearCheckedImagesForTests();
            String lower = "[{\"Id\":\"sha256:" + lowerId + "\",\"config\":{\"OnBuild\":[\"RUN echo hi\"]},"
                    + "\"history\":[{\"created_by\":\"CMD [\\\"/bin/sh\\\"]\"}]}]";
            OciCli lowerConfig = inspectCli(new ArrayList<>(), lower, absent);
            IllegalStateException fromLower = assertThrows(IllegalStateException.class,
                    () -> ImageAdmission.refuseOnBuild(lowerConfig, "example.com/lower:1", Duration.ofSeconds(5)));
            assertTrue(fromLower.getMessage().contains("carries ONBUILD instructions"));

            ImageAdmission.clearCheckedImagesForTests();
            OciCli near = inspectCli(new ArrayList<>(),
                    inspectDocument(configId, "null", "RUN echo ONBUILDER"), absent);
            ImageAdmission.refuseOnBuild(near, "example.com/near:1", Duration.ofSeconds(5));
        } finally {
            deleteTree(parent);
        }
    }

    @Test
    void readableGraphRootOnBuildIsRefused() throws Exception {
        Path root = Files.createTempDirectory("sq-onbuild-local");
        String id = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
        try {
            plant(root, id, "{\"config\":{\"OnBuild\":[\"RUN echo from-blob\"]}}");
            List<List<String>> calls = new ArrayList<>();
            OciCli cli = inspectCli(calls, cleanInspect(id), root.toString());
            IllegalStateException refused = assertThrows(IllegalStateException.class,
                    () -> ImageAdmission.refuseOnBuild(cli, "example.com/blob:1", Duration.ofSeconds(5)));
            assertTrue(refused.getMessage().contains("carries ONBUILD instructions"));
            assertTrue(calls.stream().anyMatch(argv -> argv.contains("info")));
        } finally {
            deleteTree(root);
        }
    }

    @Test
    void dockerTransportPrefixIsStrippedBeforeLocalInspect() throws Exception {
        String image = "docker://docker.io/library/eclipse-temurin:21-jdk-jammy";
        String stripped = "docker.io/library/eclipse-temurin:21-jdk-jammy";
        String id = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff";
        Path parent = Files.createTempDirectory("sq-remote-store");
        String absent = parent.resolve("graph-root").toString();
        List<List<String>> calls = new ArrayList<>();
        try {
            OciCli cli = inspectCli(calls, cleanInspect(id), absent);
            ImageAdmission.refuseOnBuild(cli, image, Duration.ofSeconds(5));
            assertTrue(calls.stream().anyMatch(argv -> argv.contains("exists") && argv.contains(stripped)));
            assertTrue(calls.stream().anyMatch(argv -> argv.contains("inspect") && argv.contains(stripped)
                    && argv.stream().noneMatch(part -> part.contains("{{"))));
            assertTrue(calls.stream().noneMatch(argv -> argv.stream().anyMatch(part -> part.contains("docker://"))));
        } finally {
            deleteTree(parent);
        }
    }

    @Test
    void externalBasesOmitScratchAndStageAliases() {
        List<ImageAdmission.ImageRef> later = ContainerfilePolicy.externalBaseImages("""
                FROM python:3.11-slim AS builder
                FROM scratch
                FROM builder
                COPY --from=builder /a /b
                """);
        assertEquals(List.of("python:3.11-slim"), later.stream().map(ImageAdmission.ImageRef::name).toList());
        List<ImageAdmission.ImageRef> adjacent = ContainerfilePolicy.externalBaseImages("""
                FROM python:3.12-slim AS base
                RUN true
                FROM base AS builder
                """);
        assertEquals(List.of("python:3.12-slim"), adjacent.stream().map(ImageAdmission.ImageRef::name).toList());
        List<ImageAdmission.ImageRef> three = ContainerfilePolicy.externalBaseImages("""
                FROM python:3.12-slim AS base
                FROM eclipse-temurin:21 AS mid
                FROM base
                """);
        assertEquals(List.of("python:3.12-slim", "eclipse-temurin:21"),
                three.stream().map(ImageAdmission.ImageRef::name).toList());
        List<ImageAdmission.ImageRef> platform = ContainerfilePolicy.externalBaseImages(
                "FROM --platform=linux/amd64 docker.io/library/alpine:3.20\n");
        assertEquals("docker.io/library/alpine:3.20", platform.get(0).name());
        assertEquals("linux/amd64", platform.get(0).platform());
        assertEquals("python:3.12", ImageAdmission.admit("docker://python:3.12"));
        assertThrows(ContainerfilePolicy.Violation.class,
                () -> ContainerfilePolicy.externalBaseImages("FROM oci-archive:./x\n"));
    }

    @Test
    void timedOutPullFailsAndNamesTheImage() {
        List<List<String>> calls = new ArrayList<>();
        OciCli cli = new OciCli() {
            @Override
            public boolean available() {
                return true;
            }

            @Override
            public String cliPath() {
                return "podman";
            }

            @Override
            public Result run(List<String> argv, byte[] stdin, Duration timeout) {
                calls.add(List.copyOf(argv));
                if (argv.contains("exists")) {
                    return new Result(1, "", "", false);
                }
                return new Result(-1, "", "", true);
            }
        };
        IllegalStateException failed = assertThrows(IllegalStateException.class,
                () -> ImageAdmission.ensureLocal(cli, "python:3.11-slim", Duration.ofSeconds(5)));
        assertTrue(failed.getMessage().contains("python:3.11-slim"));
        assertTrue(failed.getMessage().contains("could not be pulled in time"));
        assertTrue(calls.stream().anyMatch(argv -> argv.contains("pull")));
    }

    @Test
    void timedOutPresenceCheckDoesNotPull() {
        // A timed-out exists must not be treated as present, and must not start a pull of an
        // image that may already be local.
        List<List<String>> calls = new ArrayList<>();
        OciCli cli = new OciCli() {
            @Override
            public boolean available() {
                return true;
            }

            @Override
            public String cliPath() {
                return "podman";
            }

            @Override
            public Result run(List<String> argv, byte[] stdin, Duration timeout) {
                calls.add(List.copyOf(argv));
                return new Result(-1, "", "", true);
            }
        };
        IllegalStateException failed = assertThrows(IllegalStateException.class,
                () -> ImageAdmission.ensureLocal(cli, "python:3.11-slim", Duration.ofSeconds(5)));
        assertTrue(failed.getMessage().contains("python:3.11-slim"));
        assertTrue(failed.getMessage().contains("was not pulled"));
        assertTrue(calls.stream().noneMatch(argv -> argv.contains("pull")));
    }

    @Test
    void runtimeThatDidNotStartIsLeftToTheCaller() {
        List<List<String>> calls = new ArrayList<>();
        OciCli cli = recording(calls, -1, "[]");
        ImageAdmission.ensureLocal(cli, "python:3.11-slim", Duration.ofSeconds(5));
        assertTrue(calls.stream().noneMatch(argv -> argv.contains("pull")));
    }

    @Test
    void runArgvAcceptsEveryReferenceFormTheEngineRuns() {
        String digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        for (String ok : List.of(
                "sq-local/sq-builtin-node-library:1.0.0",
                "localhost/sq-docling-serve-asr:v1.18.0-asr1",
                "python:3.11-slim",
                "registry.example.com:5000/team/img:1",
                "registry.example.com/org/team/img:1",
                "docker.io/library/alpine@sha256:" + digest,
                "sha256:" + digest,
                digest)) {
            assertEquals(ok, ImageAdmission.admit(ok), ok);
            assertTrue(HardeningArgs.builder("podman", SandboxLanguage.PYTHON, ok)
                    .containerCommand(List.of("true"))
                    .build()
                    .toArgv()
                    .contains(ok), ok);
            assertTrue(StatefulRunArgs.builder("podman", ok, "c1").build().toArgv().contains(ok), ok);
        }
        assertEquals("python:3.12", ImageAdmission.admit("docker://python:3.12"));
        assertTrue(HardeningArgs.builder("podman", SandboxLanguage.PYTHON, "docker://python:3.12")
                .containerCommand(List.of("true"))
                .build()
                .toArgv()
                .contains("python:3.12"));
        assertTrue(StatefulRunArgs.builder("podman", "docker://python:3.12", "c1")
                .build().toArgv().contains("python:3.12"));
    }

    @Test
    void dockerPrefixIsLookedUpWithoutThePrefix() {
        List<List<String>> calls = new ArrayList<>();
        OciCli cli = recording(calls, 0, "");
        ImageAdmission.ensureLocal(cli, "docker://docker.io/library/alpine:3.20", Duration.ofSeconds(5));
        assertTrue(calls.stream().anyMatch(argv -> argv.contains("docker.io/library/alpine:3.20")));
        assertTrue(calls.stream().noneMatch(argv -> argv.stream().anyMatch(part -> part.startsWith("docker://"))));
        assertTrue(calls.stream().noneMatch(argv -> argv.contains("pull")));
    }

    @Test
    void platformPullsTheArchitectureTheBuildUses() {
        List<List<String>> calls = new ArrayList<>();
        OciCli cli = new OciCli() {
            @Override
            public boolean available() {
                return true;
            }

            @Override
            public String cliPath() {
                return "podman";
            }

            @Override
            public Result run(List<String> argv, byte[] stdin, Duration timeout) {
                calls.add(List.copyOf(argv));
                if (argv.contains("{{.Os}}/{{.Architecture}}")) {
                    return new Result(0, "linux/arm64\n", "", false);
                }
                return new Result(0, "", "", false);
            }
        };
        ImageAdmission.ensureLocal(cli, "docker.io/library/alpine:3.20", "linux/amd64",
                Duration.ofSeconds(5), null, false);
        assertTrue(calls.stream().anyMatch(argv -> argv.contains("pull")
                && argv.contains("--platform")
                && argv.contains("linux/amd64")
                && argv.contains("docker.io/library/alpine:3.20")));
    }

    @Test
    void pullFailureReportsTheRuntimeLineAndATimeoutSaysInTime() throws Exception {
        String stderr = captured("pull-failure.stderr");
        String stderrOld = captured("pull-failure-4.9.3.stderr");
        String missing = captured("create-missing.stderr");
        assertTrue(ImageAdmission.reportsImageMissing(missing));
        assertTrue(ImageAdmission.reportsImageMissing(captured("create-missing-4.9.3.stderr")));
        List<List<String>> calls = new ArrayList<>();
        OciCli cli = new OciCli() {
            @Override
            public boolean available() {
                return true;
            }

            @Override
            public String cliPath() {
                return "podman";
            }

            @Override
            public Result run(List<String> argv, byte[] stdin, Duration timeout) {
                calls.add(List.copyOf(argv));
                if (argv.contains("exists")) {
                    return new Result(1, "", "", false);
                }
                return new Result(125, "", stderr, false);
            }
        };
        IllegalStateException failed = assertThrows(IllegalStateException.class,
                () -> ImageAdmission.ensureLocal(cli, "docker.io/library/sq-no-such-image:does-not-exist",
                        Duration.ofSeconds(5)));
        assertFalse(failed.getMessage().contains("in time"));
        String line = ImageAdmission.boundedErrorLine(stderr);
        assertFalse(line.isEmpty());
        assertTrue(failed.getMessage().contains("could not be pulled: " + line));
        String oldLine = ImageAdmission.boundedErrorLine(stderrOld);
        assertFalse(oldLine.isEmpty());
        assertFalse(oldLine.toLowerCase(java.util.Locale.ROOT).contains("authorization"));
    }

    @Test
    void engineRecipePullsWhenTheAllowListOmitsTheRegistry() {
        HostAllowlists.setForTests("", "quay.io");
        List<List<String>> calls = new ArrayList<>();
        OciCli cli = recording(calls, 1, "");
        assertThrows(IllegalArgumentException.class,
                () -> ImageAdmission.ensureLocal(cli, "docker.io/library/alpine:3.20", Duration.ofSeconds(5)));
        assertTrue(calls.stream().noneMatch(argv -> argv.contains("pull")));

        calls.clear();
        ch.qos.logback.classic.Logger logger =
                (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(ImageAdmission.class);
        ch.qos.logback.classic.Level previous = logger.getLevel();
        ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent> app =
                new ch.qos.logback.core.read.ListAppender<>();
        app.start();
        logger.addAppender(app);
        logger.setLevel(ch.qos.logback.classic.Level.WARN);
        try {
            ImageAdmission.ensureLocal(cli, "ghcr.io/astral-sh/uv:0.8.19", null,
                    Duration.ofSeconds(5), null, true);
        } finally {
            logger.detachAppender(app);
            logger.setLevel(previous);
        }
        assertTrue(calls.stream().anyMatch(argv -> argv.contains("pull")
                && argv.contains("ghcr.io/astral-sh/uv:0.8.19")));
        assertTrue(app.list.stream().anyMatch(event -> event.getFormattedMessage().contains("ghcr.io")
                && event.getFormattedMessage().contains("sqs.sandbox.allowed-registries")));
    }

    private static String captured(String name) throws IOException {
        try (InputStream in = ImageAdmissionTest.class.getResourceAsStream("/podman/" + name)) {
            if (in == null) {
                throw new IOException(name);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static void plant(Path root, String id, String json) throws IOException {
        Path dir = root.resolve("overlay-images").resolve(id);
        Files.createDirectories(dir);
        String fileName = "=" + Base64.getEncoder().encodeToString(
                ("sha256:" + id).getBytes(StandardCharsets.US_ASCII));
        Files.writeString(dir.resolve(fileName), json);
    }

    private static OciCli storeCli(List<List<String>> calls, Path root, String id, int existsExit) {
        return new OciCli() {
            @Override
            public boolean available() {
                return true;
            }

            @Override
            public String cliPath() {
                return "podman";
            }

            @Override
            public Result run(List<String> argv, byte[] stdin, Duration timeout) {
                calls.add(List.copyOf(argv));
                if (argv.contains("exists")) {
                    return new Result(existsExit, "", "", false);
                }
                if (argv.contains("info")) {
                    return new Result(0, root.toString(), "", false);
                }
                if (argv.contains("{{.Id}}")) {
                    return new Result(0, "sha256:" + id, "", false);
                }
                if (argv.contains("inspect")) {
                    return new Result(0, cleanInspect(id), "", false);
                }
                return new Result(0, "", "", false);
            }
        };
    }

    private static String cleanInspect(String id) {
        return inspectDocument(id, "null", "CMD [\"/bin/sh\"]");
    }

    private static String inspectDocument(String id, String onBuildJson, String createdBy) {
        String escaped = createdBy.replace("\\", "\\\\").replace("\"", "\\\"");
        return "[{\"Id\":\"sha256:" + id + "\",\"Config\":{\"OnBuild\":" + onBuildJson
                + "},\"History\":[{\"created_by\":\"" + escaped + "\"}]}]";
    }

    private static void deleteTree(Path root) throws IOException {
        if (root == null || !Files.exists(root)) {
            return;
        }
        try (var walk = Files.walk(root)) {
            walk.sorted(java.util.Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                    // The assertion does not need the temp tree.
                }
            });
        }
    }

    private static RecordingCli inspectCli(List<List<String>> calls, String inspectJson, String graphRoot) {
        return new RecordingCli(calls, inspectJson, graphRoot);
    }

    private static final class RecordingCli implements OciCli {
        private final List<List<String>> calls;
        private final String inspectJson;
        private final String graphRoot;
        private int infoExit;

        private RecordingCli(List<List<String>> calls, String inspectJson, String graphRoot) {
            this.calls = calls;
            this.inspectJson = inspectJson;
            this.graphRoot = graphRoot;
        }

        @Override
        public boolean available() {
            return true;
        }

        @Override
        public String cliPath() {
            return "podman";
        }

        @Override
        public Result run(List<String> argv, byte[] stdin, Duration timeout) {
            calls.add(List.copyOf(argv));
            if (argv.contains("exists")) {
                return new Result(0, "", "", false);
            }
            if (argv.contains("info")) {
                return new Result(infoExit, infoExit == 0 ? graphRoot : "", "info failed", false);
            }
            if (argv.contains("inspect")) {
                return new Result(0, inspectJson, "", false);
            }
            return new Result(0, "", "", false);
        }
    }

    private static OciCli recording(List<List<String>> calls, int existsExit, String onBuild) {
        return new OciCli() {
            @Override
            public boolean available() {
                return true;
            }

            @Override
            public String cliPath() {
                return "podman";
            }

            @Override
            public Result run(List<String> argv, byte[] stdin, Duration timeout) {
                calls.add(List.copyOf(argv));
                if (argv.contains("exists")) {
                    return new Result(existsExit, "", "", false);
                }
                if (argv.contains("inspect")) {
                    return new Result(0, onBuild, "", false);
                }
                return new Result(0, "", "", false);
            }
        };
    }
}
