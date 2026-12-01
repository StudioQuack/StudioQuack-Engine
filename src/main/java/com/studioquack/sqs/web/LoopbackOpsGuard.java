package com.studioquack.sqs.web;

import com.studioquack.sqs.secrets.OwnerOnlyFiles;
import jakarta.servlet.http.HttpServletRequest;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.Optional;

/**
 * Admission check shared by the host-local ops endpoints ({@code local-uninstall},
 * {@code replaced}, {@code health} detail).
 *
 * <p>Requires a loopback caller, rejects browser-originated requests ({@code Origin}/{@code Referer}),
 * and authenticates destructive host operations against the owner-restricted
 * {@code <dataDir>/config/host-op.token} secret generated on daemon boot.
 */
@Slf4j
public final class LoopbackOpsGuard {

    /** Header carrying the host-op token (or installer/legacy marker where permitted). */
    public static final String HOST_OP_HEADER = "X-SQS-Host-Op";

    static final String TOKEN_RELATIVE_PATH = "config/host-op.token";
    private static final int TOKEN_BYTES = 32;
    private static final SecureRandom RANDOM = new SecureRandom();

    private static volatile String activeToken;
    private static volatile boolean requireToken;

    private LoopbackOpsGuard() {
    }

    /**
     * Loads an existing valid {@code <dataDir>/config/host-op.token} or atomically generates a fresh
     * 32-byte (64-hex) owner-restricted token at boot.
     */
    public static synchronized String initHostOpToken(Path dataDir, boolean requireTokenMode) throws IOException {
        Path base = dataDir == null ? Path.of("./data") : dataDir;
        Path tokenFile = base.resolve(TOKEN_RELATIVE_PATH);
        String token = null;
        if (Files.exists(tokenFile, LinkOption.NOFOLLOW_LINKS)) {
            if (Files.isSymbolicLink(tokenFile)) {
                throw new IOException("Refusing symbolic link host-op token file: " + tokenFile);
            }
            if (Files.isRegularFile(tokenFile, LinkOption.NOFOLLOW_LINKS)) {
                String existing = Files.readString(tokenFile, StandardCharsets.US_ASCII).trim();
                if (existing.matches("[0-9a-fA-F]{32,128}")) {
                    OwnerOnlyFiles.restrictFileToOwner(tokenFile);
                    token = existing;
                }
            }
        }
        if (token == null) {
            byte[] raw = new byte[TOKEN_BYTES];
            RANDOM.nextBytes(raw);
            token = HexFormat.of().formatHex(raw);
            OwnerOnlyFiles.writeAtomic(tokenFile, (token + "\n").getBytes(StandardCharsets.US_ASCII));
        }
        activeToken = token;
        requireToken = requireTokenMode;
        return token;
    }

    /** Package-private test reset seam. */
    static synchronized void resetForTests() {
        activeToken = null;
        requireToken = false;
    }

    /**
     * @return a short rejection reason, or empty when the request is admissible
     */
    public static Optional<String> rejectReason(HttpServletRequest request) {
        if (!isLoopback(request)) {
            return Optional.of("loopback-only");
        }
        if (request.getHeader("Origin") != null || request.getHeader("Referer") != null) {
            return Optional.of("browser-originated request refused");
        }
        String marker = request.getHeader(HOST_OP_HEADER);
        if (marker == null || marker.isBlank()) {
            return Optional.of("missing " + HOST_OP_HEADER + " header");
        }
        String provided = marker.trim();
        String uri = request.getRequestURI();
        boolean isHealthRead = "GET".equalsIgnoreCase(request.getMethod())
                && uri != null
                && uri.endsWith("/ops/health");
        if (isHealthRead) {
            if ("installer".equals(provided) || "1".equals(provided) || matchesActiveToken(provided)) {
                return Optional.empty();
            }
            return Optional.of("invalid " + HOST_OP_HEADER + " token");
        }
        if (matchesActiveToken(provided)) {
            return Optional.empty();
        }
        if (!requireToken && "1".equals(provided)) {
            log.warn("ops: static {}: 1 accepted in legacy compatibility mode for {}; "
                    + "update host scripts to send <dataDir>/{}", HOST_OP_HEADER, uri, TOKEN_RELATIVE_PATH);
            return Optional.empty();
        }
        return Optional.of("invalid " + HOST_OP_HEADER + " token");
    }

    private static boolean matchesActiveToken(String provided) {
        String expected = activeToken;
        if (expected == null || expected.isEmpty() || provided == null || provided.isEmpty()) {
            return false;
        }
        return MessageDigest.isEqual(
                provided.getBytes(StandardCharsets.UTF_8),
                expected.getBytes(StandardCharsets.UTF_8));
    }

    /** True when the request originates from a loopback address (127.0.0.1 / ::1). */
    static boolean isLoopback(HttpServletRequest request) {
        String remote = request.getRemoteAddr();
        if (remote == null || remote.isBlank()) {
            return false;
        }
        try {
            return InetAddress.getByName(remote).isLoopbackAddress();
        } catch (Exception e) {
            // Unresolvable remote address → fail closed.
            return false;
        }
    }
}
