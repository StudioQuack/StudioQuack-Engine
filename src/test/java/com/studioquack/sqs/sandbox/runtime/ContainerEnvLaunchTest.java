package com.studioquack.sqs.sandbox.runtime;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Env values stay off argv AND off the host podman process environment (0600 --env-file only). */
class ContainerEnvLaunchTest {

    @TempDir
    Path dir;

    @Test
    void all_container_env_vars_travel_via_0600_env_file_and_never_enter_host_process_env() throws Exception {
        Map<String, String> env = Map.of(
                "SQ_CONTEXT", "blob-secret-value\r\nline2",
                "SQ_HELPER_BEARER", "bearer-secret",
                "Path", "/tmp/hijack",
                "CONTAINERS_CONF", "/tmp/evil.conf");
        List<String> argv = new ArrayList<>(List.of("podman", "run", "--rm", "img"));
        ContainerEnv.appendNameOnly(argv, env);
        assertTrue(pair(argv, "-e", "SQ_CONTEXT") >= 0);
        assertTrue(pair(argv, "-e", "SQ_HELPER_BEARER") >= 0);
        assertFalse(argv.stream().anyMatch(a -> a.contains("blob-secret-value") || a.contains("bearer-secret")));

        ContainerEnv.Prepared prepared = ContainerEnv.prepare(argv, env, dir);
        assertTrue(prepared.childEnv().isEmpty(), "zero vars in host podman ProcessBuilder.environment()");
        assertFalse(prepared.argv().contains("-e"), "all -e NAME flags replaced by --env-file");
        assertEquals("--env-file", prepared.argv().get(2));
        String fileContent = Files.readString(prepared.envFile());
        assertTrue(fileContent.contains("SQ_CONTEXT=blob-secret-valueline2\n"), "CR/LF stripped cleanly");
        assertTrue(fileContent.contains("SQ_HELPER_BEARER=bearer-secret\n"));
        assertTrue(fileContent.contains("Path=/tmp/hijack\n"));
        assertTrue(fileContent.contains("CONTAINERS_CONF=/tmp/evil.conf\n"));
        ContainerEnv.deleteQuietly(prepared.envFile());

        if (!System.getProperty("os.name", "").toLowerCase().contains("win")) {
            String previous = System.setProperty("sqs.dataDir", dir.toString());
            try {
                Path out = dir.resolve("out.txt");
                Path fakePodman = dir.resolve("fake-podman.sh");
                Files.writeString(fakePodman, """
                        #!/bin/sh
                        # Host process env must NOT carry container secrets or client-control overrides.
                        if [ -n "${SQ_CONTEXT:-}" ] || [ -n "${CONTAINERS_CONF:-}" ]; then
                          echo "LEAKED_TO_HOST_ENV" > "$4"
                          exit 9
                        fi
                        # $1=run $2=--env-file $3=<path> $4=<out>
                        grep -E '^(SQ_CONTEXT|SQ_HELPER_BEARER)=' "$3" > "$4"
                        """);
                assertTrue(fakePodman.toFile().setExecutable(true));
                List<String> launch = new ArrayList<>(List.of(
                        fakePodman.toString(), "run", out.toString()));
                ContainerEnv.appendNameOnly(launch, env);
                CliRunner.Result result = CliRunner.run(launch, null, Duration.ofSeconds(5), 1024, 1024, env);
                assertEquals(0, result.exitCode(), result.stderr());
                String captured = Files.readString(out);
                assertTrue(captured.contains("SQ_CONTEXT=blob-secret-valueline2"));
                assertTrue(captured.contains("SQ_HELPER_BEARER=bearer-secret"));
            } finally {
                if (previous == null) {
                    System.clearProperty("sqs.dataDir");
                } else {
                    System.setProperty("sqs.dataDir", previous);
                }
            }
        }
    }

    @Test
    void invalid_env_keys_and_case_insensitive_client_control_are_detected() {
        assertThrows(IllegalArgumentException.class,
                () -> ContainerEnv.appendNameOnly(new ArrayList<>(), Map.of("BAD-KEY", "1")));
        assertThrows(IllegalArgumentException.class,
                () -> ContainerEnv.prepare(List.of("podman", "run"), Map.of("1INVALID", "1"), dir));
        assertThrows(IllegalArgumentException.class,
                () -> ContainerEnv.prepare(List.of("podman", "run"), Map.of("A=B", "1"), dir));
        assertTrue(ContainerEnv.isClientControl("Path"));
        assertTrue(ContainerEnv.isClientControl("ld_preload"));
        assertTrue(ContainerEnv.isClientControl("containers_conf"));
        assertTrue(ContainerEnv.isClientControl("OPENSSL_CONF"));
    }

    private static int pair(List<String> argv, String a, String b) {
        for (int i = 0; i + 1 < argv.size(); i++) {
            if (argv.get(i).equals(a) && argv.get(i + 1).equals(b)) {
                return i;
            }
        }
        return -1;
    }
}
