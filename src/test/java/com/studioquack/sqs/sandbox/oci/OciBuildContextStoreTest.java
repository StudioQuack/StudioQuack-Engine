package com.studioquack.sqs.sandbox.oci;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Context materialisation, caps, cleanup, resolve-under-root defence. */
class OciBuildContextStoreTest {

    private static final String BUILD_ID = "550e8400-e29b-41d4-a716-446655440000";

    @TempDir
    Path tempDir;

    private OciBuildContextStore store;

    @BeforeEach
    void setUp() {
        store = new OciBuildContextStore(tempDir);
    }

    @Test
    void writeFile_createsNestedDirsAndTracksQuota() throws IOException {
        byte[] body = "class Index {}".getBytes(StandardCharsets.UTF_8);
        Path written = store.writeFile(BUILD_ID, "src/main/java/Index.java", body);

        assertTrue(Files.isRegularFile(written));
        assertEquals(new String(body, StandardCharsets.UTF_8), Files.readString(written));
        assertEquals(1, store.entryCount(BUILD_ID));
        assertEquals(body.length, store.totalBytes(BUILD_ID));
        assertTrue(store.contextExists(BUILD_ID));
        assertEquals(tempDir.resolve("oci-build").resolve(BUILD_ID).normalize(),
                store.contextDir(BUILD_ID));
    }

    @Test
    void writeFile_replaceSamePath_doesNotIncreaseEntryCount() throws IOException {
        store.writeFile(BUILD_ID, "Containerfile", "FROM a".getBytes(StandardCharsets.UTF_8));
        store.writeFile(BUILD_ID, "Containerfile", "FROM bbb".getBytes(StandardCharsets.UTF_8));

        assertEquals(1, store.entryCount(BUILD_ID));
        assertEquals(8, store.totalBytes(BUILD_ID)); // "FROM bbb"
    }

    @Test
    void writeFile_rejectsOversizeFile() {
        byte[] huge = new byte[(int) OciBuildContextStore.MAX_FILE_BYTES + 1];
        assertThrows(IllegalArgumentException.class,
                () -> store.writeFile(BUILD_ID, "big.bin", huge));
        assertEquals(0, store.entryCount(BUILD_ID));
        assertFalse(store.contextExists(BUILD_ID));
    }

    @Test
    void writeFile_allowsManyFiles() throws IOException {
        // No entry-count cap: 600 tiny files stay under the byte budgets and write.
        for (int i = 0; i < 600; i++) {
            store.writeFile(BUILD_ID, "f" + i + ".txt", "x".getBytes(StandardCharsets.UTF_8));
        }
        assertEquals(600, store.entryCount(BUILD_ID));
    }

    @Test
    void writeFile_rejectsOverWorkspaceTotal() throws IOException {
        // Stay under per-file 5 MiB; exceed 50 MiB total with 11 × ~4.8 MiB.
        int chunk = (int) (4.8 * 1024 * 1024);
        byte[] payload = new byte[chunk];
        for (int i = 0; i < 10; i++) {
            store.writeFile(BUILD_ID, "chunk-" + i + ".bin", payload);
        }
        assertTrue(store.totalBytes(BUILD_ID) <= OciBuildContextStore.MAX_WORKSPACE_BYTES);
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> store.writeFile(BUILD_ID, "chunk-overflow.bin", payload));
        assertTrue(ex.getMessage().toLowerCase().contains("50"));
    }

    @Test
    void writeFile_rejectsTraversalPaths() {
        byte[] body = "x".getBytes(StandardCharsets.UTF_8);
        assertThrows(IllegalArgumentException.class,
                () -> store.writeFile(BUILD_ID, "../x", body));
        assertThrows(IllegalArgumentException.class,
                () -> store.writeFile(BUILD_ID, "/abs", body));
        assertThrows(IllegalArgumentException.class,
                () -> store.writeFile(BUILD_ID, "a\\b", body));
        assertThrows(IllegalArgumentException.class,
                () -> store.writeFile(BUILD_ID, "a/./b", body));
        assertThrows(IllegalArgumentException.class,
                () -> store.writeFile(BUILD_ID, "", body));
        assertThrows(IllegalArgumentException.class,
                () -> store.writeFile(BUILD_ID, "a/b/", body));
    }

    @Test
    void ensureUnderRoot_refusesEscapingResolvedPath() {
        Path root = tempDir.resolve("oci-build").resolve(BUILD_ID);
        Path outside = tempDir.resolve("outside.txt");
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> OciBuildContextStore.ensureUnderRoot(root, outside));
        assertTrue(ex.getMessage().toLowerCase().contains("escapes"));
    }

    @Test
    void deleteContext_removesTreeAndQuota() throws IOException {
        store.writeFile(BUILD_ID, "src/a.txt", "hello".getBytes(StandardCharsets.UTF_8));
        store.writeFile(BUILD_ID, "src/nested/b.txt", "world".getBytes(StandardCharsets.UTF_8));
        assertTrue(store.contextExists(BUILD_ID));

        store.deleteContext(BUILD_ID);

        assertFalse(store.contextExists(BUILD_ID));
        assertEquals(0, store.entryCount(BUILD_ID));
        assertEquals(0L, store.totalBytes(BUILD_ID));
        assertFalse(Files.exists(tempDir.resolve("oci-build").resolve(BUILD_ID)));
        // Best-effort: second delete must not throw.
        store.deleteContext(BUILD_ID);
    }

    @Test
    void startupSweepsStaleContextsAndSeedsFreshQuotas() throws IOException {
        java.time.Instant t0 = java.time.Instant.parse("2026-12-01T00:00:00Z");
        OciBuildContextStore initial = new OciBuildContextStore(
                tempDir, java.time.Clock.fixed(t0, java.time.ZoneOffset.UTC));
        initial.writeFile("stale-build", "a.txt", "stale".getBytes(StandardCharsets.UTF_8));
        initial.writeFile("fresh-build", "b.txt", "fresh-bytes".getBytes(StandardCharsets.UTF_8));

        // Age stale-build past 2h TTL while keeping fresh-build recent.
        Path staleDir = initial.contextDir("stale-build");
        java.nio.file.attribute.FileTime oldTime = java.nio.file.attribute.FileTime.from(
                t0.minus(java.time.Duration.ofHours(3)));
        Files.setLastModifiedTime(staleDir.resolve("a.txt"), oldTime);
        Files.setLastModifiedTime(staleDir, oldTime);

        OciBuildContextStore restarted = new OciBuildContextStore(
                tempDir, java.time.Clock.fixed(t0, java.time.ZoneOffset.UTC));

        assertFalse(restarted.contextExists("stale-build"), "stale context > 2h must be swept on startup");
        assertTrue(restarted.contextExists("fresh-build"), "fresh context <= 2h must survive");
        assertEquals(11L, restarted.totalBytes("fresh-build"), "quota seeded from disk on restart");
        assertEquals(11L, restarted.daemonTotalBytes(), "daemon-wide total seeded on restart");
    }

    @Test
    void enforcesDaemonWide250MibStagingCeiling() throws IOException {
        // 5 workspaces × 50 MiB = 250 MiB; the 6th workspace write must be refused.
        byte[] fiveMib = new byte[(int) OciBuildContextStore.MAX_FILE_BYTES];
        for (int ws = 0; ws < 5; ws++) {
            String bid = "ws-" + ws;
            for (int f = 0; f < 10; f++) {
                store.writeFile(bid, "part-" + f + ".bin", fiveMib);
            }
        }
        assertEquals(OciBuildContextStore.MAX_DAEMON_STAGING_BYTES, store.daemonTotalBytes());
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> store.writeFile("ws-overflow", "extra.bin", new byte[]{1}));
        assertTrue(ex.getMessage().contains("250"), ex.getMessage());
        assertEquals(0L, store.totalBytes("ws-overflow"));
    }

    @Test
    void writeFile_refusesSymlinkEscapeAndRollsBackQuota() throws IOException {
        Path outsideDir = tempDir.resolve("outside-secret");
        Files.createDirectories(outsideDir);
        Path ctxDir = store.contextDir(BUILD_ID);
        Files.createDirectories(ctxDir);
        Path linkDir = ctxDir.resolve("linked");
        try {
            Files.createSymbolicLink(linkDir, outsideDir);
        } catch (UnsupportedOperationException | IOException symlinkUnsupported) {
            return;
        }

        assertThrows(IllegalArgumentException.class,
                () -> store.writeFile(BUILD_ID, "linked/pwn.txt", "evil".getBytes(StandardCharsets.UTF_8)));
        assertEquals(0L, store.totalBytes(BUILD_ID), "failed symlink write must roll back workspace quota");
        assertEquals(0L, store.daemonTotalBytes(), "failed symlink write must roll back daemon quota");
        assertFalse(Files.exists(outsideDir.resolve("pwn.txt")));
    }
}
