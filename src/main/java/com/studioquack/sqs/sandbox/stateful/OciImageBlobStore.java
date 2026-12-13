package com.studioquack.sqs.sandbox.stateful;

import lombok.extern.slf4j.Slf4j;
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

    public OciImageBlobStore(StatefulRuntimeProperties props) {
        this.props = props;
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
        return store(ref, in, MAX_BLOB_BYTES);
    }

    StoredBlob store(String ref, InputStream in, long maxBytes) throws IOException {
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
            try {
                Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException ex) {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
            }
        } finally {
            Files.deleteIfExists(tmp);
        }
        Path legacy = legacyPathFor(ref);
        if (!legacy.equals(target)) {
            try {
                Files.deleteIfExists(legacy);
            } catch (IOException ignore) {
                // Best-effort cleanup of superseded legacy filename after atomic replacement.
            }
        }
        log.info("oci-blob stored ref={} path={} bytes={}", ref, target, n);
        return new StoredBlob(target, n);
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

    /** A stored tarball: its on-disk path + byte count. */
    public record StoredBlob(Path path, long bytes) {
    }
}
