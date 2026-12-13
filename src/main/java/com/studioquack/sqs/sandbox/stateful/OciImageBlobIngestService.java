package com.studioquack.sqs.sandbox.stateful;

import com.studioquack.sqs.sandbox.stateful.StatefulInstanceManager.LoadResult;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Shared upload-direct-to-daemon OCI image ingress logic, extracted from {@code
 * OciImageUploadController} so it can be reused verbatim by BOTH ingress fronts without a second
 * execution path.
 */
@Slf4j
@Component
public class OciImageBlobIngestService {

    private final StatefulRuntimeProperties props;
    private final OciImageBlobStore blobStore;
    private final StatefulInstanceManager manager;
    private final OciImageDigestReporter digestReporter;
    private final boolean requireDigest;

    /** Tests construct this without requiring a digest header. */
    public OciImageBlobIngestService(StatefulRuntimeProperties props,
                                     OciImageBlobStore blobStore,
                                     StatefulInstanceManager manager,
                                     OciImageDigestReporter digestReporter) {
        this(props, blobStore, manager, digestReporter, false);
    }

    @Autowired
    public OciImageBlobIngestService(StatefulRuntimeProperties props,
                                     OciImageBlobStore blobStore,
                                     StatefulInstanceManager manager,
                                     OciImageDigestReporter digestReporter,
                                     @Value("${sqs.oci.ingest.require-digest:false}") boolean requireDigest) {
        this.props = props;
        this.blobStore = blobStore;
        this.manager = manager;
        this.digestReporter = digestReporter;
        this.requireDigest = requireDigest;
    }

    /**
     * A transport-neutral ingress outcome: the HTTP status to reply with + the JSON body map. Both
     * the servlet controller and the JDK-HttpServer overlay listener render this the same way.
     */
    public record Result(int httpStatus, Map<String, Object> body) {
    }

    /**
     * Authenticates, stores the tarball, {@code podman load}s it, and reports the digest — identical
     * to the original controller flow. The caller owns nothing after the call: the {@code body} stream
     * is fully consumed and closed here.
     *
     * @param ref The (env-scoped) image ref path variable.
     */
    public Result ingest(String ref, String envId, String displayName,
                         InputStream body, String presentedBearer) {
        return ingest(ref, envId, displayName, body, presentedBearer, null);
    }

    /**
     * When {@code expectedSha256} is present it must be 64 hex characters, optionally prefixed
     * with {@code sha256:}. A blank value skips the check unless digest headers are required.
     * A mismatch is refused before {@code podman load}. {@code expectedSha512} is checked the
     * same way when the caller supplies it.
     */
    public Result ingest(String ref, String envId, String displayName,
                         InputStream body, String presentedBearer, String expectedSha256) {
        return ingest(ref, envId, displayName, body, presentedBearer, expectedSha256, null);
    }

    public Result ingest(String ref, String envId, String displayName,
                         InputStream body, String presentedBearer,
                         String expectedSha256, String expectedSha512) {
        // 0) Fail-closed: no configured upload token → the endpoint is disabled.
        String configured = props.getUploadToken();
        if (StringUtils.isBlank(configured)) {
            log.warn("oci-image upload rejected reason=ingress_disabled (no sqs.sandbox.oci.upload-token)");
            return error(503, "Error_IngressDisabled", "OCI image upload ingress is not enabled on this daemon.");
        }

        // 1) Authenticate LOCALLY — constant-time bearer compare (401 on missing / no match).
        if (StringUtils.isBlank(presentedBearer)) {
            return error(401, "Error_MissingToken", "Authorization bearer token is required.");
        }
        if (!constantTimeEquals(presentedBearer, configured.trim())) {
            log.warn("oci-image upload rejected reason=invalid_token ref={}", ref);
            return error(401, "Error_InvalidToken", "Invalid upload token.");
        }
        if (requireDigest && (expectedSha256 == null || expectedSha256.isBlank())) {
            return error(400, "Error_MissingDigest", "X-SQ-Expected-Sha256 is required.");
        }

        // 2) Stream the tarball to the blob store (512 MiB ceiling), then podman load.
        OciImageBlobStore.StoredBlob stored;
        try (InputStream in = body) {
            stored = blobStore.store(ref, in);
        } catch (OciImageBlobStore.TooLarge e) {
            log.warn("oci-image upload rejected reason=too_large ref={}: {}", ref, e.getMessage());
            return error(413, "Error_RequestBodyTooLarge", e.getMessage());
        } catch (Exception e) {
            log.warn("oci-image upload stream failed ref={}: {}", ref, e.toString());
            return error(500, "Error_UploadFailed", "Failed to store the uploaded image blob.");
        }
        if (stored.bytes() <= 0) {
            return error(400, "Error_EmptyUpload", "The uploaded image blob was empty.");
        }
        if (expectedSha256 != null && !expectedSha256.isBlank()) {
            String expected = normalizeSha256(expectedSha256);
            if (expected == null) {
                deleteQuietly(stored.path());
                return error(400, "Error_BadDigest", "Expected SHA-256 must be 64 hex characters.");
            }
            String actual;
            try {
                actual = sha256Hex(stored.path());
            } catch (IOException e) {
                deleteQuietly(stored.path());
                log.warn("oci-image upload digest failed ref={}: {}", ref, e.toString());
                return error(500, "Error_UploadFailed", "Failed to hash the uploaded image blob.");
            }
            if (!MessageDigest.isEqual(expected.getBytes(StandardCharsets.UTF_8),
                    actual.getBytes(StandardCharsets.UTF_8))) {
                deleteQuietly(stored.path());
                log.warn("oci-image upload rejected reason=digest_mismatch ref={}", ref);
                return error(400, "Error_DigestMismatch",
                        "Uploaded blob does not match the expected SHA-256.");
            }
            try {
                blobStore.pinSha256(ref, expected);
            } catch (IOException e) {
                deleteQuietly(stored.path());
                log.warn("oci-image upload digest pin failed ref={}: {}", ref, e.toString());
                return error(500, "Error_UploadFailed", "Failed to record the expected SHA-256.");
            }
        }
        if (expectedSha512 != null && !expectedSha512.isBlank()) {
            String expected = normalizeSha512(expectedSha512);
            if (expected == null) {
                deleteQuietly(stored.path());
                return error(400, "Error_BadDigest", "Expected SHA-512 must be 128 hex characters.");
            }
            String actual;
            try {
                actual = sha512Hex(stored.path());
            } catch (IOException e) {
                deleteQuietly(stored.path());
                log.warn("oci-image upload digest failed ref={}: {}", ref, e.toString());
                return error(500, "Error_UploadFailed", "Failed to hash the uploaded image blob.");
            }
            if (!MessageDigest.isEqual(expected.getBytes(StandardCharsets.UTF_8),
                    actual.getBytes(StandardCharsets.UTF_8))) {
                deleteQuietly(stored.path());
                log.warn("oci-image upload rejected reason=digest_mismatch ref={}", ref);
                return error(400, "Error_DigestMismatch",
                        "Uploaded blob does not match the expected SHA-512.");
            }
        }

        LoadResult load = manager.loadImage(envId, ref, displayName);

        // 3) Report the digest back to the control plane registry (best-effort; command-result is
        // canonical).
        boolean reported = false;
        if (StatefulStatus.LOADED.equals(load.status())) {
            reported = digestReporter.report(envId, ref, load.digest(), load.status());
        }

        Map<String, Object> body2 = new LinkedHashMap<>();
        body2.put("ref", load.ref());
        body2.put("digest", load.digest());
        body2.put("status", load.status());
        body2.put("bytes", stored.bytes());
        body2.put("digestReported", reported);
        int code = StatefulStatus.LOADED.equals(load.status()) ? 200 : 502;
        log.info("oci-image upload ref={} bytes={} status={} digestReported={}",
                ref, stored.bytes(), load.status(), reported);
        return new Result(code, body2);
    }

    /** Accepts 64 hex characters, with or without a {@code sha256:} prefix. */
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
        return value.toLowerCase(Locale.ROOT);
    }

    /** Accepts 128 hex characters, with or without a {@code sha512:} prefix. */
    static String normalizeSha512(String raw) {
        if (raw == null) {
            return null;
        }
        String value = raw.trim();
        if (value.regionMatches(true, 0, "sha512:", 0, "sha512:".length())) {
            value = value.substring("sha512:".length());
        }
        if (value.length() != 128) {
            return null;
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            boolean hex = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
            if (!hex) {
                return null;
            }
        }
        return value.toLowerCase(Locale.ROOT);
    }

    private static String sha256Hex(Path path) throws IOException {
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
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
        return HexFormat.of().formatHex(digest.digest());
    }

    private static String sha512Hex(Path path) throws IOException {
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-512");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-512 unavailable", e);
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
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void deleteQuietly(Path path) {
        if (path == null) {
            return;
        }
        try {
            Files.deleteIfExists(path);
            Files.deleteIfExists(Path.of(path.toString() + ".sha256"));
        } catch (IOException ignored) {
            // The mismatch is already refused; a leftover file must not be loaded later.
        }
    }

    /** Constant-time equality so the token compare does not leak length/prefix via timing. */
    private static boolean constantTimeEquals(String a, String b) {
        if (a == null || b == null) {
            return false;
        }
        return MessageDigest.isEqual(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
    }

    private static Result error(int status, String code, String message) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("errorCode", code);
        body.put("message", message == null ? "" : message);
        return new Result(status, body);
    }
}
