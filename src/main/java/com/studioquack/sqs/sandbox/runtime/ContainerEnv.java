package com.studioquack.sqs.sandbox.runtime;

import com.studioquack.sqs.secrets.OwnerOnlyFiles;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Container environment values must not appear in the podman argv or the host podman process
 * environment. {@code /proc/<pid>/cmdline} is world-readable, and host {@code podman} client
 * process environment variables can retarget binaries, TLS trust, or storage configuration.
 * All container variables are passed exclusively via a mode-0600 {@code --env-file}.
 */
public final class ContainerEnv {

    /** Strict POSIX environment variable identifier syntax. */
    private static final Pattern ENV_KEY = Pattern.compile("^[A-Za-z_][A-Za-z0-9_]*$");

    /**
     * Env names that change how the podman <em>client</em> resolves binaries,
     * libraries, TLS certificates, or its API socket/storage. Checked case-insensitively
     * as defense-in-depth alongside {@code --env-file} delivery.
     */
    static final Set<String> CLIENT_CONTROL = Set.of(
            "LD_PRELOAD", "LD_LIBRARY_PATH", "LD_AUDIT", "LD_DEBUG", "LD_PROFILE", "LD_ORIGIN_PATH",
            "LD_SHOW_AUXV", "LD_DYNAMIC_WEAK",
            "DYLD_INSERT_LIBRARIES", "DYLD_LIBRARY_PATH", "DYLD_FRAMEWORK_PATH",
            "DYLD_FALLBACK_LIBRARY_PATH", "DYLD_FALLBACK_FRAMEWORK_PATH",
            "PATH", "HOME", "USER", "LOGNAME", "SHELL", "TMPDIR", "TMP", "TEMP",
            "XDG_RUNTIME_DIR", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME",
            "DBUS_SESSION_BUS_ADDRESS", "SSH_AUTH_SOCK",
            "CONTAINERS_CONF", "CONTAINERS_CONF_OVERRIDE", "CONTAINERS_STORAGE_CONF",
            "CONTAINERS_REGISTRIES_CONF", "CONTAINERS_POLICY_JSON",
            "CONTAINER_HOST", "CONTAINER_CONNECTION", "CONTAINER_SSHKEY", "REGISTRY_AUTH_FILE",
            "OPENSSL_CONF", "OPENSSL_ENGINES", "OPENSSL_MODULES", "SSL_CERT_FILE", "SSL_CERT_DIR",
            "GCONV_PATH", "LOCPATH", "HOSTALIASES", "TZDIR", "NLSPATH");

    /** Argv plus the (always empty) host child-process environment and the 0600 {@code --env-file}. */
    public record Prepared(List<String> argv, Map<String, String> childEnv, Path envFile) {
    }

    private ContainerEnv() {
    }

    /** True when {@code key} is a valid POSIX environment variable name. */
    public static boolean isValidKey(String key) {
        return key != null && ENV_KEY.matcher(key).matches();
    }

    /** Case-insensitive defense-in-depth check for host client-control variables. */
    public static boolean isClientControl(String key) {
        if (key == null || key.isEmpty()) {
            return false;
        }
        String upper = key.toUpperCase(Locale.ROOT);
        return CLIENT_CONTROL.contains(upper)
                || upper.startsWith("LD_")
                || upper.startsWith("DYLD_")
                || upper.startsWith("CONTAINERS_")
                || upper.startsWith("CONTAINER_")
                || upper.startsWith("XDG_");
    }

    /** Appends {@code -e NAME} for every entry after validating key syntax. Values are not placed in argv. */
    public static void appendNameOnly(List<String> argv, Map<String, String> env) {
        if (env == null || env.isEmpty()) {
            return;
        }
        for (Map.Entry<String, String> e : env.entrySet()) {
            String key = e.getKey();
            if (key == null || key.isBlank()) {
                throw new IllegalArgumentException("container env key must not be blank");
            }
            if (!isValidKey(key)) {
                throw new IllegalArgumentException("invalid container env key: " + key);
            }
            argv.add("-e");
            argv.add(key);
        }
    }

    /**
     * Writes ALL {@code containerEnv} entries into a mode-0600 {@code --env-file} (stripping
     * {@code \r}/{@code \n} in values and validating keys against {@code ^[A-Za-z_][A-Za-z0-9_]*$}),
     * removes bare {@code -e NAME} flags from {@code argv}, and leaves {@code childEnv} empty so
     * zero container/job environment variables enter the host {@code podman} process environment.
     */
    public static Prepared prepare(List<String> argv, Map<String, String> containerEnv, Path dataDir) {
        Map<String, String> file = new LinkedHashMap<>();
        if (containerEnv != null) {
            for (Map.Entry<String, String> e : containerEnv.entrySet()) {
                String key = e.getKey();
                if (key == null || key.isBlank()) {
                    throw new IllegalArgumentException("container env key must not be blank");
                }
                if (!isValidKey(key)) {
                    throw new IllegalArgumentException("invalid container env key: " + key);
                }
                String rawVal = e.getValue() == null ? "" : e.getValue();
                if (rawVal.indexOf('\0') >= 0) {
                    throw new IllegalStateException(
                            "container env " + key + " contains NUL and cannot be passed to the sandbox");
                }
                String cleanVal = rawVal.replace("\r", "").replace("\n", "");
                file.put(key, cleanVal);
            }
        }
        List<String> out = stripClientControlFlags(argv, file.keySet());
        Path envFile = null;
        if (!file.isEmpty()) {
            if (dataDir == null) {
                throw new IllegalStateException("container env-file requires the daemon data directory");
            }
            envFile = writeEnvFile(dataDir, file);
            if (out.size() >= 2) {
                out.add(2, envFile.toAbsolutePath().toString());
                out.add(2, "--env-file");
            } else {
                out.add("--env-file");
                out.add(envFile.toAbsolutePath().toString());
            }
        }
        return new Prepared(List.copyOf(out), Map.of(), envFile);
    }

    /**
     * Daemon data directory: Spring {@code sqs.data-dir} (system property or {@code SQS_DATA_DIR}),
     * then {@code sqs.dataDir}, else {@code ./data}.
     */
    public static Path dataDir() {
        String configured = firstNonBlank(
                System.getProperty("sqs.data-dir"),
                System.getenv("SQS_DATA_DIR"),
                System.getProperty("sqs.dataDir"));
        if (configured == null) {
            // A Surefire JVM has no Spring data-dir binding. Keep those files out of the working tree.
            String command = String.valueOf(System.getProperty("sun.java.command"));
            String classpath = String.valueOf(System.getProperty("java.class.path"));
            boolean testJvm = command.contains("surefire") || classpath.contains("surefire");
            configured = testJvm
                    ? Path.of(System.getProperty("java.io.tmpdir"), "sqs-test-data").toString()
                    : "./data";
        }
        return Path.of(configured);
    }

    private static String firstNonBlank(String... values) {
        if (values == null) {
            return null;
        }
        for (String value : values) {
            if (value != null && !value.isBlank()) {
                return value;
            }
        }
        return null;
    }

    public static void deleteQuietly(Path file) {
        if (file == null) {
            return;
        }
        try {
            Files.deleteIfExists(file);
        } catch (IOException ignore) {
            // best-effort; the file is mode 0600 under the data dir
        }
    }

    private static List<String> stripClientControlFlags(List<String> argv, Set<String> names) {
        if (argv == null || argv.isEmpty() || names.isEmpty()) {
            return argv == null ? List.of() : new ArrayList<>(argv);
        }
        List<String> out = new ArrayList<>(argv.size());
        for (int i = 0; i < argv.size(); i++) {
            String token = argv.get(i);
            if ("-e".equals(token) && i + 1 < argv.size()) {
                String next = argv.get(i + 1);
                int eq = next.indexOf('=');
                String name = eq < 0 ? next : next.substring(0, eq);
                if (names.contains(name)) {
                    i++;
                    continue;
                }
            }
            out.add(token);
        }
        return out;
    }

    /**
     * {@code KEY=VALUE} lines, mode 0600, under {@code <dataDir>/container-env}
     * (directory 0700). Values never appear in the returned path.
     */
    private static Path writeEnvFile(Path dataDir, Map<String, String> vars) {
        StringBuilder body = new StringBuilder();
        for (Map.Entry<String, String> e : vars.entrySet()) {
            if (!isValidKey(e.getKey())
                    || e.getValue().indexOf('\n') >= 0 || e.getValue().indexOf('\r') >= 0
                    || e.getValue().indexOf('\0') >= 0) {
                throw new IllegalStateException(
                        "container env " + e.getKey() + " cannot be passed to the sandbox");
            }
            body.append(e.getKey()).append('=').append(e.getValue()).append('\n');
        }
        try {
            Path dir = dataDir.toAbsolutePath().normalize().resolve("container-env");
            Files.createDirectories(dir);
            posix(dir, "rwx------");
            Path dest = dir.resolve("env-" + UUID.randomUUID() + ".env");
            // Owner-only on POSIX (0600) and on Windows ACLs.
            OwnerOnlyFiles.writeAtomic(dest, body.toString().getBytes(StandardCharsets.UTF_8));
            return dest;
        } catch (IOException e) {
            throw new IllegalStateException("could not write the container env-file: " + e.getClass().getSimpleName());
        }
    }

    private static void posix(Path path, String mode) {
        try {
            Files.setPosixFilePermissions(path, PosixFilePermissions.fromString(mode));
        } catch (UnsupportedOperationException ignore) {
            // non-POSIX (Windows): the directory is still under the daemon data dir
        } catch (IOException ignore) {
            // best-effort; the subsequent re-read of seccomp is a different path
        }
    }
}
