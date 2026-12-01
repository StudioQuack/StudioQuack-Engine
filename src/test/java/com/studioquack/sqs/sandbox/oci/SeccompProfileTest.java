package com.studioquack.sqs.sandbox.oci;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Seccomp baseline path, POSIX modes, and tamper detection. */
class SeccompProfileTest {

    @TempDir
    Path dir;

    @Test
    void writes_under_the_data_dir_with_owner_only_modes() throws Exception {
        SeccompProfile.configure(dir);
        String path = SeccompProfile.profilePath(false);
        assertNotNull(path);
        Path file = Path.of(path);
        assertEquals(dir.resolve("seccomp").resolve("seccomp-baseline.json").toAbsolutePath().normalize(),
                file.toAbsolutePath().normalize());
        assertTrue(file.startsWith(dir.toAbsolutePath().normalize()));
        if (supportsPosix()) {
            assertEquals(PosixFilePermissions.fromString("rwx------"),
                    Files.getPosixFilePermissions(file.getParent()));
            assertEquals(PosixFilePermissions.fromString("rw-------"),
                    Files.getPosixFilePermissions(file));
        }
    }

    @Test
    void tampered_bytes_are_not_trusted_and_required_refuses_an_unwritable_dir() throws Exception {
        SeccompProfile.configure(dir);
        String path = SeccompProfile.profilePath(false);
        assertNotNull(path);
        Files.writeString(Path.of(path), "{}\n");
        assertFalse(SeccompProfile.contentMatches(Path.of(path)));

        Path notADirectory = dir.resolve("not-a-dir");
        Files.writeString(notADirectory, "x");
        SeccompProfile.configure(notADirectory);
        assertNull(SeccompProfile.profilePath(false));
        assertThrows(IllegalStateException.class, () -> SeccompProfile.profilePath(true));
    }

    @Test
    void baseline_includes_namespace_and_mount_api_denies_and_concurrent_materialise_is_safe() throws Exception {
        SeccompProfile.configure(dir);
        String path = SeccompProfile.profilePath(true);
        String json = Files.readString(Path.of(path));
        assertTrue(json.contains("\"SCMP_ACT_ALLOW\""));
        for (String syscall : java.util.List.of(
                "chroot", "setns", "fsopen", "fsmount", "fsconfig",
                "mount_setattr", "fspick", "quotactl_fd")) {
            assertTrue(json.contains("\"" + syscall + "\""), "missing syscall deny: " + syscall);
        }
        // Concurrent calls skip redundant writes and leave no temp files behind.
        java.util.List<Thread> threads = new java.util.ArrayList<>();
        java.util.concurrent.atomic.AtomicReference<Throwable> err = new java.util.concurrent.atomic.AtomicReference<>();
        for (int i = 0; i < 8; i++) {
            Thread t = new Thread(() -> {
                try {
                    assertEquals(path, SeccompProfile.profilePath(true));
                } catch (Throwable ex) {
                    err.compareAndSet(null, ex);
                }
            });
            threads.add(t);
            t.start();
        }
        for (Thread t : threads) {
            t.join();
        }
        assertNull(err.get());
        try (var files = Files.list(Path.of(path).getParent())) {
            assertEquals(1L, files.count(), "only seccomp-baseline.json remains");
        }
    }

    private static boolean supportsPosix() {
        return !System.getProperty("os.name", "").toLowerCase().contains("win");
    }
}
