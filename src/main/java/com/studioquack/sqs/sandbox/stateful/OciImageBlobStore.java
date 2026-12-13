package com.studioquack.sqs.sandbox.stateful;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * The daemon-local OCI image blob store. The upload ingress streams an image tarball straight to
 * disk here (SIZE-STREAMED, no base64 cap — the large-artifact path the heartbeat channel
 * deliberately avoids, mirroring the log-download rationale) and {@link StatefulInstanceManager}
 * reads the same path for {@code podman load}.
 */
@Slf4j
@Component
public class OciImageBlobStore {

    private final StatefulRuntimeProperties props;
    private final boolean requireDigest;

    public OciImageBlobStore(StatefulRuntimeProperties props) {
        this(props, true);
    }

    @Autowired
    public OciImageBlobStore(StatefulRuntimeProperties props,
                             @Value("${sqs.oci.ingest.require-digest:true}") boolean requireDigest) {
        this.props = props;
        this.requireDigest = requireDigest;
    }

    /**
     * Collision-free tarball path for {@code ref} ({@code <blobStore>/<sha256(ref)>.tar}), falling
     * back to the legacy sanitised filename on read/delete when an upgraded host still holds a
     * pre-upgrade tarball and the hashed path has not been written yet.
     */
    public Path pathFor(String ref) {
        Path hashed = hashedPathFor(ref);
        if (Files.exists(hashed)) {
            return hashed;
        }
        Path legacy = legacyPathFor(ref);
        if (Files.exists(legacy)) {
            return legacy;
        }
        return hashed;
    }

    Path hashedPathFor(String ref) {
        return Path.of(props.getBlobStore(), sha256Hex(ref == null ? "" : ref) + ".tar");
    }

    Path legacyPathFor(String ref) {
        String safe = ref == null ? "" : ref.replaceAll("[^A-Za-z0-9._-]", "_");
        return Path.of(props.getBlobStore(), safe + ".tar");
    }

    private static String sha256Hex(String value) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    /**
     * Streams {@code in} to the ref's tarball path (create dirs, replace existing atomically),
     * returning the bytes written. Never deletes an existing valid {@code target} if a concurrent
     * or oversized upload fails.
     */
    public StoredBlob store(String ref, InputStream in) throws IOException {
        return store(ref, in, MAX_BLOB_BYTES, null);
    }

    public StoredBlob store(String ref, InputStream in, String expectedSha256) throws IOException {
        return store(ref, in, MAX_BLOB_BYTES, expectedSha256);
    }

    StoredBlob store(String ref, InputStream in, long maxBytes) throws IOException {
        return store(ref, in, maxBytes, null);
    }

    StoredBlob store(String ref, InputStream in, long maxBytes, String expectedSha256) throws IOException {
        Path target = hashedPathFor(ref);
        Path blobDir = target.getParent();
        Files.createDirectories(blobDir);
        Path tmp = Files.createTempFile(blobDir, "blob-", ".part");
        long n = 0L;
        try {
            try (var out = Files.newOutputStream(tmp)) {
                byte[] buf = new byte[64 * 1024];
                int r;
                while ((r = in.read(buf)) >= 0) {
                    if (n + r > maxBytes) {
                        throw new TooLarge(maxBytes);
                    }
                    out.write(buf, 0, r);
                    n += r;
                }
            }
            String actual = sha256Hex(tmp);
            if (expectedSha256 != null && !expectedSha256.isBlank()) {
                String expected = normalizeSha256(expectedSha256);
                if (expected == null) {
                    throw new BadDigest("Expected SHA-256 must be 64 hex characters.");
                }
                if (!expected.equals(actual)) {
                    throw new DigestMismatch("Uploaded blob does not match the expected SHA-256.");
                }
            }
            try {
                Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException ex) {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
            }
            Files.writeString(sidecar(target), actual, StandardCharsets.UTF_8);
        } finally {
            Files.deleteIfExists(tmp);
        }
        Path legacy = legacyPathFor(ref);
        if (!legacy.equals(target)) {
            try {
                Files.deleteIfExists(legacy);
                Files.deleteIfExists(sidecar(legacy));
            } catch (IOException ignore) {
                // Best-effort cleanup of superseded legacy filename after atomic replacement.
            }
        }
        log.info("oci-blob stored ref={} path={} bytes={}", ref, target, n);
        return new StoredBlob(target, n);
    }

    /**
     * Re-hashes {@code ref} before {@code podman load}. A missing pin is written from the bytes on
     * disk when digest checks are required. A mismatch is refused.
     */
    public void verifyForLoad(String ref, String expectedSha256) throws IOException {
        Path tar = pathFor(ref);
        if (!Files.isRegularFile(tar)) {
            throw new IOException("no blob");
        }
        String actual = sha256Hex(tar);
        String pinned = readSidecar(tar);
        String expected = null;
        if (expectedSha256 != null && !expectedSha256.isBlank()) {
            expected = normalizeSha256(expectedSha256);
            if (expected == null) {
                throw new BadDigest("Expected SHA-256 must be 64 hex characters.");
            }
        }
        if (pinned == null && expected == null) {
            if (requireDigest) {
                Files.writeString(sidecar(tar), actual, StandardCharsets.UTF_8);
            }
            return;
        }
        if (pinned != null && !pinned.equalsIgnoreCase(actual)) {
            throw new DigestMismatch("tarball does not match the pinned SHA-256");
        }
        if (expected != null && !expected.equalsIgnoreCase(actual)) {
            throw new DigestMismatch("tarball does not match the expected SHA-256");
        }
        if (pinned == null) {
            Files.writeString(sidecar(tar), actual, StandardCharsets.UTF_8);
        }
    }

    private static String readSidecar(Path blob) throws IOException {
        Path side = sidecar(blob);
        if (!Files.isRegularFile(side)) {
            return null;
        }
        String value = Files.readString(side).trim();
        return value.isEmpty() ? null : value;
    }

    static String normalizeSha256(String raw) {
        if (raw == null) {
            return null;
        }
        String value = raw.trim();
        if (value.regionMatches(true, 0, "sha256:", 0, "sha256:".length())) {
            value = value.substring("sha256:".length());
        }
        if (value.length() != 64) {
            return null;
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            boolean hex = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
            if (!hex) {
                return null;
            }
        }
        return value.toLowerCase(java.util.Locale.ROOT);
    }

    /** Writes the digest pinned for {@code ref}. A later load refuses a blob that no longer matches. */
    public void pinSha256(String ref, String hex) throws IOException {
        if (hex == null || hex.isBlank()) {
            return;
        }
        Path blob = pathFor(ref);
        Files.writeString(sidecar(blob), hex.trim().toLowerCase(java.util.Locale.ROOT), StandardCharsets.UTF_8);
    }

    /** The digest pinned beside {@code ref}'s tarball, or {@code null} when this blob was stored without one. */
    public String pinnedSha256(String ref) {
        Path blob = pathFor(ref);
        Path side = sidecar(blob);
        if (!Files.isRegularFile(side)) {
            return null;
        }
        try {
            String value = Files.readString(side).trim();
            return value.isEmpty() ? null : value;
        } catch (IOException e) {
            log.warn("oci-blob digest sidecar unreadable ref={}: {}", ref, e.toString());
            return null;
        }
    }

    public void deletePin(Path blob) {
        if (blob == null) {
            return;
        }
        try {
            Files.deleteIfExists(sidecar(blob));
        } catch (IOException ignored) {
            // The tarball delete is the caller's concern.
        }
    }

    private static Path sidecar(Path blob) {
        return Path.of(blob.toString() + ".sha256");
    }

    /** SHA-256 hex of a stored tarball. */
    public static String sha256Hex(Path path) throws IOException {
        java.security.MessageDigest digest;
        try {
            digest = java.security.MessageDigest.getInstance("SHA-256");
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
        try (InputStream in = Files.newInputStream(path)) {
            byte[] buf = new byte[64 * 1024];
            int n;
            while ((n = in.read(buf)) >= 0) {
                if (n > 0) {
                    digest.update(buf, 0, n);
                }
            }
        }
        return java.util.HexFormat.of().formatHex(digest.digest());
    }

    /** Hard ceiling on an OCI tarball ingest. */
    public static final long MAX_BLOB_BYTES = 512L * 1024 * 1024;

    public static final class TooLarge extends IOException {
        public TooLarge(long maxBytes) {
            super("OCI blob exceeded " + maxBytes + " bytes");
        }
    }

    /** The uploaded bytes do not match the caller's SHA-256. The previous tarball is left in place. */
    public static final class DigestMismatch extends IOException {
        public DigestMismatch(String message) {
            super(message);
        }
    }

    /** The caller supplied a SHA-256 that is not 64 hex characters. */
    public static final class BadDigest extends IOException {
        public BadDigest(String message) {
            super(message);
        }
    }

    /** A stored tarball: its on-disk path + byte count. */
    public record StoredBlob(Path path, long bytes) {
    }
}
