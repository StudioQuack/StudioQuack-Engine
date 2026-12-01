package com.studioquack.sqs.secrets.os;

import com.studioquack.sqs.secrets.OwnerOnlyFiles;
import lombok.extern.slf4j.Slf4j;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.security.SecureRandom;
import java.util.List;
import java.util.Optional;

/**
 * Derives the machine-bound master key for {@link MachineBoundFileSecretManager}.
 *
 * <p>Version 2 combines the host's {@code machine-id(5)} with a persistent 32-byte random key stored
 * at {@code <dataDir>/secrets/machine-bound-local.key} (mode {@code 0600} inside a {@code 0700}
 * directory) and an optional {@code CREDENTIALS_DIRECTORY} credential when supplied by the service
 * manager, while preserving Version 1 derivation so pre-upgrade entries open seamlessly.
 */
@Slf4j
final class MachineBoundKeySource {

    /** Legacy v1 HKDF salt. Used only to open an existing entry once so it can be re-sealed. */
    private static final byte[] SALT_V1 =
            "com.studioquack.sqs.machine-bound.v1".getBytes(StandardCharsets.UTF_8);

    /** Version 2 HKDF salt combining machine-id + local 0600 random key (+ optional systemd cred). */
    static final byte[] SALT_V2 =
            "com.studioquack.sqs.machine-bound.v2".getBytes(StandardCharsets.UTF_8);

    static final String LOCAL_KEY_RELATIVE_PATH = "secrets/machine-bound-local.key";
    static final String SYSTEMD_CREDENTIAL_NAME = "sqs-machine-bound.key";

    private static final List<Path> LINUX_MACHINE_ID_PATHS = List.of(
            Path.of("/etc/machine-id"),
            Path.of("/var/lib/dbus/machine-id"));

    private static final int KEY_BYTES = 32;
    private static final SecureRandom RANDOM = new SecureRandom();

    private MachineBoundKeySource() {
    }

    /**
     * Derives the legacy v1 host machine-bound AES-256 key, or empty when no usable machine identity
     * exists on this platform (non-Linux hosts use their native persistent stores instead).
     *
     * @param servicePrefix The custody namespace ({@code sqs.secrets.os.service-prefix}); used as the
     * HKDF {@code info} so two prefixes on one host derive distinct keys
     */
    static Optional<SecretKeySpec> derive(String servicePrefix) {
        if (!isLinuxHost()) {
            return Optional.empty();
        }
        return deriveV1(LINUX_MACHINE_ID_PATHS, servicePrefix);
    }

    /** Package-private seam for deterministic v1 derivation in unit tests. */
    static Optional<SecretKeySpec> deriveV1(List<Path> machineIdPaths, String servicePrefix) {
        return readMachineId(machineIdPaths)
                .map(id -> hkdfSha256(id.getBytes(StandardCharsets.UTF_8), SALT_V1,
                        infoBytes(servicePrefix), KEY_BYTES))
                .map(raw -> new SecretKeySpec(raw, "AES"));
    }

    /**
     * Derives the v2 AES-256 key combining {@code machineId || 0x00 || localRandomKey} (plus optional
     * {@code CREDENTIALS_DIRECTORY} credential when present), persisting the 32-byte local random key
     * atomically on first boot.
     */
    static Optional<SecretKeySpec> deriveV2(Path dataDir, String servicePrefix) {
        if (!isLinuxHost() || dataDir == null) {
            return Optional.empty();
        }
        return deriveV2(LINUX_MACHINE_ID_PATHS, dataDir, servicePrefix, systemCredentialsDir());
    }

    /** Package-private seam for hermetic v2 derivation and migration tests on any OS. */
    static Optional<SecretKeySpec> deriveV2(List<Path> machineIdPaths,
                                            Path dataDir,
                                            String servicePrefix,
                                            Path credentialsDir) {
        Optional<String> idOpt = readMachineId(machineIdPaths);
        if (idOpt.isEmpty() || dataDir == null) {
            return Optional.empty();
        }
        byte[] localKey = loadOrCreateLocalKey(dataDir.resolve(LOCAL_KEY_RELATIVE_PATH));
        byte[] idBytes = idOpt.get().getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream ikm = new ByteArrayOutputStream(idBytes.length + 1 + localKey.length + 64);
        ikm.writeBytes(idBytes);
        ikm.write(0x00);
        ikm.writeBytes(localKey);
        readOptionalCredential(credentialsDir).ifPresent(cred -> {
            ikm.write(0x00);
            ikm.writeBytes(cred);
        });
        byte[] raw = hkdfSha256(ikm.toByteArray(), SALT_V2, infoBytes(servicePrefix), KEY_BYTES);
        return Optional.of(new SecretKeySpec(raw, "AES"));
    }

    private static void refuseGroupOrWorldReadable(Path keyFile) throws IOException {
        try {
            java.util.Set<PosixFilePermission> perms =
                    Files.getPosixFilePermissions(keyFile, LinkOption.NOFOLLOW_LINKS);
            if (perms.contains(PosixFilePermission.GROUP_READ)
                    || perms.contains(PosixFilePermission.GROUP_WRITE)
                    || perms.contains(PosixFilePermission.GROUP_EXECUTE)
                    || perms.contains(PosixFilePermission.OTHERS_READ)
                    || perms.contains(PosixFilePermission.OTHERS_WRITE)
                    || perms.contains(PosixFilePermission.OTHERS_EXECUTE)) {
                throw new SecretStoreUnavailableException(
                        "machine-bound local key is group or world accessible");
            }
        } catch (UnsupportedOperationException ignored) {
            // Non-POSIX filesystems have no group/world mode bits to test.
        }
    }

    static byte[] loadOrCreateLocalKey(Path keyFile) {
        try {
            if (Files.exists(keyFile, LinkOption.NOFOLLOW_LINKS)) {
                if (Files.isSymbolicLink(keyFile) || !Files.isRegularFile(keyFile, LinkOption.NOFOLLOW_LINKS)) {
                    throw new SecretStoreUnavailableException(
                            "machine-bound local key path is not a regular file: " + keyFile);
                }
                refuseGroupOrWorldReadable(keyFile);
                byte[] existing = Files.readAllBytes(keyFile);
                if (existing.length != KEY_BYTES) {
                    throw new SecretStoreUnavailableException(
                            "machine-bound local key has unexpected length (" + existing.length + " bytes): " + keyFile);
                }
                OwnerOnlyFiles.restrictFileToOwner(keyFile);
                return existing;
            }
            byte[] generated = new byte[KEY_BYTES];
            RANDOM.nextBytes(generated);
            OwnerOnlyFiles.writeAtomic(keyFile, generated);
            return generated;
        } catch (SecretStoreUnavailableException e) {
            throw e;
        } catch (IOException e) {
            throw new SecretStoreUnavailableException(
                    "failed to load or persist machine-bound local key at " + keyFile, e);
        }
    }

    private static Optional<byte[]> readOptionalCredential(Path credentialsDir) {
        if (credentialsDir == null) {
            return Optional.empty();
        }
        Path credFile = credentialsDir.resolve(SYSTEMD_CREDENTIAL_NAME);
        try {
            if (!Files.exists(credFile, LinkOption.NOFOLLOW_LINKS)) {
                return Optional.empty();
            }
            if (Files.isSymbolicLink(credFile) || !Files.isRegularFile(credFile, LinkOption.NOFOLLOW_LINKS)) {
                log.warn("machine-bound key source: ignoring non-regular credential {}", credFile);
                return Optional.empty();
            }
            byte[] cred = Files.readAllBytes(credFile);
            return cred.length == 0 ? Optional.empty() : Optional.of(cred);
        } catch (IOException e) {
            throw new SecretStoreUnavailableException(
                    "machine-bound key source: credential exists but could not be read: " + credFile, e);
        }
    }

    private static Path systemCredentialsDir() {
        String env = System.getenv("CREDENTIALS_DIRECTORY");
        return (env == null || env.isBlank()) ? null : Path.of(env.trim());
    }

    private static boolean isLinuxHost() {
        return System.getProperty("os.name", "").toLowerCase().contains("linux");
    }

    /** First readable, well-formed machine-id wins; a malformed one is skipped with a warning. */
    static Optional<String> readMachineId(List<Path> paths) {
        for (Path p : paths) {
            try {
                if (!Files.isRegularFile(p)) {
                    continue;
                }
                String id = Files.readString(p, StandardCharsets.UTF_8).trim();
                if (id.matches("[0-9a-fA-F]{32}")) {
                    return Optional.of(id.toLowerCase());
                }
                log.warn("machine-bound key source: {} does not contain a 32-hex machine-id — skipping", p);
            } catch (Exception e) {
                log.warn("machine-bound key source: could not read {} ({}) — trying next", p, e.getMessage());
            }
        }
        return Optional.empty();
    }

    private static byte[] infoBytes(String servicePrefix) {
        String info = (servicePrefix == null || servicePrefix.isBlank())
                ? "com.studioquack.sqs" : servicePrefix.trim();
        return info.getBytes(StandardCharsets.UTF_8);
    }

    /** RFC 5869 HKDF-SHA256, extract + single-block expand (output ≤ 32 bytes by construction). */
    static byte[] hkdfSha256(byte[] ikm, byte[] salt, byte[] info, int length) {
        if (length < 1 || length > 32) {
            throw new IllegalArgumentException("HKDF-SHA256 single-block output must be 1..32 bytes");
        }
        try {
            Mac hmac = Mac.getInstance("HmacSHA256");
            // Extract: PRK = HMAC-Hash(salt, IKM). RFC 5869: a zero salt means HashLen zero bytes.
            byte[] actualSalt = (salt == null || salt.length == 0) ? new byte[32] : salt;
            hmac.init(new SecretKeySpec(actualSalt, "HmacSHA256"));
            byte[] prk = hmac.doFinal(ikm);
            // Expand (one block): T(1) = HMAC-Hash(PRK, info || 0x01).
            hmac.init(new SecretKeySpec(prk, "HmacSHA256"));
            hmac.update(info == null ? new byte[0] : info);
            hmac.update((byte) 0x01);
            byte[] t = hmac.doFinal();
            byte[] out = new byte[length];
            System.arraycopy(t, 0, out, 0, length);
            return out;
        } catch (Exception e) {
            throw new IllegalStateException("HKDF-SHA256 derivation failed", e);
        }
    }
}
