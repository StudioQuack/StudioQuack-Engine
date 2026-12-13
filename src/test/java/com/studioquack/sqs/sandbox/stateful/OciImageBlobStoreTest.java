package com.studioquack.sqs.sandbox.stateful;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OciImageBlobStoreTest {

    @TempDir
    Path tmp;

    private OciImageBlobStore store() {
        StatefulRuntimeProperties props = new StatefulRuntimeProperties();
        props.setBlobStore(tmp.resolve("blobs").toString());
        return new OciImageBlobStore(props);
    }

    @Test
    void store_acceptsBodyAtLimit() throws Exception {
        byte[] body = "abcd".getBytes(StandardCharsets.UTF_8);
        OciImageBlobStore.StoredBlob stored =
                store().store("env/img:1", new ByteArrayInputStream(body), 4);
        assertEquals(4, stored.bytes());
        assertTrue(Files.exists(stored.path()));
        assertFalse(Files.exists(stored.path().resolveSibling("env_img_1.tar.part")));
    }

    @Test
    void store_rejectsOversizedAndLeavesNoPartial() throws Exception {
        byte[] body = "abcde".getBytes(StandardCharsets.UTF_8);
        OciImageBlobStore s = store();
        assertThrows(OciImageBlobStore.TooLarge.class,
                () -> s.store("env/img:1", new ByteArrayInputStream(body), 4));
        Path target = s.pathFor("env/img:1");
        assertFalse(Files.exists(target));
        try (var stream = Files.list(target.getParent())) {
            assertEquals(0L, stream.count(), "unique .part file must be deleted on TooLarge");
        }
    }

    @Test
    void sh055_avoidsRefCollisions_preservesExistingTargetOnFailure_andFallsBackToLegacy() throws Exception {
        OciImageBlobStore s = store();
        s.store("org/app:1", new ByteArrayInputStream("v1".getBytes(StandardCharsets.UTF_8)), 16);
        s.store("org_app_1", new ByteArrayInputStream("v2".getBytes(StandardCharsets.UTF_8)), 16);
        assertEquals("v1", Files.readString(s.pathFor("org/app:1")));
        assertEquals("v2", Files.readString(s.pathFor("org_app_1")));

        // Failed oversized upload for org/app:1 must NOT delete the existing valid tarball!
        assertThrows(OciImageBlobStore.TooLarge.class,
                () -> s.store("org/app:1", new ByteArrayInputStream("toolarge".getBytes(StandardCharsets.UTF_8)), 4));
        assertEquals("v1", Files.readString(s.pathFor("org/app:1")));

        // Legacy pre-upgrade filename fallback on read when hashed file does not exist yet.
        Path legacy = s.legacyPathFor("legacy/img:2");
        Files.writeString(legacy, "legacy-tar");
        assertEquals(legacy, s.pathFor("legacy/img:2"));
    }

    @Test
    void store_alwaysWritesSha256Sidecar() throws Exception {
        OciImageBlobStore s = store();
        byte[] body = "tar-bytes".getBytes(StandardCharsets.UTF_8);
        s.store("img:1", new ByteArrayInputStream(body), body.length);
        String hex = sha256(body);
        assertEquals(hex, s.pinnedSha256("img:1"));
        assertEquals(hex, Files.readString(Path.of(s.pathFor("img:1").toString() + ".sha256")).trim());
    }

    @Test
    void load_backfillsMissingSidecar_andRefusesTamper() throws Exception {
        OciImageBlobStore s = store();
        Path tar = s.pathFor("legacy/img:9");
        Files.createDirectories(tar.getParent());
        byte[] body = "legacy-tar".getBytes(StandardCharsets.UTF_8);
        Files.write(tar, body);
        assertNull(s.pinnedSha256("legacy/img:9"));
        s.verifyForLoad("legacy/img:9", null);
        assertEquals(sha256(body), s.pinnedSha256("legacy/img:9"));

        Files.write(tar, "tampered".getBytes(StandardCharsets.UTF_8));
        assertThrows(OciImageBlobStore.DigestMismatch.class, () -> s.verifyForLoad("legacy/img:9", null));
    }

    @Test
    void requireDigestFalse_skipsBackfill_butStillRefusesABadPin() throws Exception {
        StatefulRuntimeProperties props = new StatefulRuntimeProperties();
        props.setBlobStore(tmp.resolve("blobs-optional").toString());
        OciImageBlobStore s = new OciImageBlobStore(props, false);
        Path tar = s.pathFor("img:opt");
        Files.createDirectories(tar.getParent());
        Files.write(tar, "plain".getBytes(StandardCharsets.UTF_8));
        s.verifyForLoad("img:opt", null);
        assertNull(s.pinnedSha256("img:opt"));
        Files.writeString(Path.of(tar.toString() + ".sha256"), "ab".repeat(32));
        assertThrows(OciImageBlobStore.DigestMismatch.class, () -> s.verifyForLoad("img:opt", null));
    }

    private static String sha256(byte[] body) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(body));
    }
}

class OciImageBlobIngestServiceTest {

    @TempDir
    Path tmp;

    @Test
    void ingest_oversize_returns413_andDoesNotLoad() throws Exception {
        StatefulRuntimeProperties props = new StatefulRuntimeProperties();
        props.setBlobStore(tmp.resolve("blobs").toString());
        props.setUploadToken("tok");
        OciImageBlobStore blobStore = new OciImageBlobStore(props) {
            @Override
            public StoredBlob store(String ref, java.io.InputStream in) throws java.io.IOException {
                return store(ref, in, 4);
            }
        };
        StatefulInstanceManager manager = mock(StatefulInstanceManager.class);
        OciImageDigestReporter reporter = mock(OciImageDigestReporter.class);
        OciImageBlobIngestService ingest =
                new OciImageBlobIngestService(props, blobStore, manager, reporter);

        OciImageBlobIngestService.Result r = ingest.ingest(
                "env/img:1", "env", "n",
                new ByteArrayInputStream("abcde".getBytes(StandardCharsets.UTF_8)),
                "tok");

        assertEquals(413, r.httpStatus());
        assertEquals("Error_RequestBodyTooLarge", r.body().get("errorCode"));
        verify(manager, never()).loadImage(any(), any(), any());
        assertFalse(Files.exists(blobStore.pathFor("env/img:1")));
    }

    @Test
    void ingest_matchingDigest_loads_andMismatchDoesNot() throws Exception {
        StatefulRuntimeProperties props = new StatefulRuntimeProperties();
        props.setBlobStore(tmp.resolve("blobs").toString());
        props.setUploadToken("tok");
        OciImageBlobStore blobStore = new OciImageBlobStore(props);
        StatefulInstanceManager manager = mock(StatefulInstanceManager.class);
        when(manager.loadImage(any(), any(), any())).thenReturn(
                new StatefulInstanceManager.LoadResult("my-image", "sha256:abc", StatefulStatus.LOADED));
        OciImageDigestReporter reporter = mock(OciImageDigestReporter.class);
        OciImageBlobIngestService ingest =
                new OciImageBlobIngestService(props, blobStore, manager, reporter);
        byte[] body = "hello-tar".getBytes(StandardCharsets.UTF_8);
        String digest = sha256(body);

        OciImageBlobIngestService.Result ok = ingest.ingest(
                "my-image", "env", "n", new ByteArrayInputStream(body), "tok", "sha256:" + digest);
        assertEquals(200, ok.httpStatus());
        assertEquals(digest, blobStore.pinnedSha256("my-image"));
        verify(manager).loadImage(eq("env"), eq("my-image"), eq("n"));

        OciImageBlobIngestService.Result mismatch = ingest.ingest(
                "my-image", "env", "n", new ByteArrayInputStream(body), "tok", "a".repeat(64));
        assertEquals(400, mismatch.httpStatus());
        assertEquals("Error_DigestMismatch", mismatch.body().get("errorCode"));
        verify(manager, times(1)).loadImage(any(), any(), any());
        assertEquals("hello-tar", Files.readString(blobStore.pathFor("my-image")));
        assertEquals(digest, blobStore.pinnedSha256("my-image"));

        OciImageBlobIngestService.Result bad = ingest.ingest(
                "my-image", "env", "n", new ByteArrayInputStream(body), "tok", "not-a-digest");
        assertEquals(400, bad.httpStatus());
        assertEquals("Error_BadDigest", bad.body().get("errorCode"));
    }

    @Test
    void ingest_withoutExpectedDigest_stillPinsSha256_whenRequired() throws Exception {
        StatefulRuntimeProperties props = new StatefulRuntimeProperties();
        props.setBlobStore(tmp.resolve("blobs-required").toString());
        props.setUploadToken("tok");
        OciImageBlobStore blobStore = new OciImageBlobStore(props, true);
        StatefulInstanceManager manager = mock(StatefulInstanceManager.class);
        when(manager.loadImage(any(), any(), any())).thenReturn(
                new StatefulInstanceManager.LoadResult("img:req", "sha256:abc", StatefulStatus.LOADED));
        OciImageBlobIngestService ingest =
                new OciImageBlobIngestService(props, blobStore, manager, mock(OciImageDigestReporter.class), true);
        byte[] body = "required-tar".getBytes(StandardCharsets.UTF_8);
        OciImageBlobIngestService.Result ok = ingest.ingest(
                "img:req", "env", "n", new ByteArrayInputStream(body), "tok");
        assertEquals(200, ok.httpStatus());
        assertEquals(sha256(body), blobStore.pinnedSha256("img:req"));
    }

    private static String sha256(byte[] body) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(body));
    }
}
