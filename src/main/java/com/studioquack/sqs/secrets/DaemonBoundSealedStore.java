package com.studioquack.sqs.secrets;

import com.studioquack.sqs.secrets.os.OsSecretManager;

import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.Optional;

/**
 * Daemon-bound at-rest custody for small secret files (enrolment bearer, mTLS identity private
 * key, kemIkm). Generalises the proven {@code EngineLockMaterialStore} pattern: the bytes on disk
 * are AES-256-GCM sealed under a key that lives ONLY in the host {@link OsSecretManager}
 * (env-scoped namespace), so a copied file is useless off this engine.
 */
public final class DaemonBoundSealedStore {

    /** File magic — version-tagged, distinct from the engine-lock ("SQLK1") blob. */
    public static final byte[] MAGIC = "SQDB1".getBytes(StandardCharsets.US_ASCII);

    private static final int NONCE_BYTES = 12;
    private static final int TAG_BITS = 128;
    private static final int KEY_BYTES = 32;
    private static final SecureRandom RANDOM = new SecureRandom();

    private final OsSecretManager osSecrets;
    private final SecretStoreNamespace namespace;
    private final String envId;
    /** Purpose discriminator, e.g. {@code "kem-ikm"} — drives both the OS account and the AAD. */
    private final String purpose;
    private final Path file;

    /**
     * @param osSecrets Host OS secret manager (may be unavailable → seal throws, load empty)
     * @param namespace Env-scoped service namespace
     * @param envId
     * @param purpose Short purpose tag, e.g. {@code "kem-ikm"}, {@code "mtls-identity-key"},
     * {@code "enrollment-bearer"} — used for the OS account and the AAD
     * @param file
     */
    public DaemonBoundSealedStore(OsSecretManager osSecrets,
                                  SecretStoreNamespace namespace,
                                  String envId,
                                  String purpose,
                                  Path file) {
        if (purpose == null || purpose.isBlank()) {
            throw new IllegalArgumentException("DaemonBoundSealedStore: purpose is required");
        }
        if (file == null) {
            throw new IllegalArgumentException("DaemonBoundSealedStore: file is required");
        }
        this.osSecrets = osSecrets;
        this.namespace = namespace;
        this.envId = envId == null ? "" : envId.trim();
        this.purpose = purpose.trim();
        this.file = file;
    }

    /** True when this host can hold the sealing key (OS store reachable). */
    public boolean custodyAvailable() {
        return osSecrets != null && osSecrets.available();
    }

    private static boolean ownerOnly(Path file) {
        try {
            java.util.Set<PosixFilePermission> perms =
                    Files.getPosixFilePermissions(file, LinkOption.NOFOLLOW_LINKS);
            return !perms.contains(PosixFilePermission.GROUP_READ)
                    && !perms.contains(PosixFilePermission.GROUP_WRITE)
                    && !perms.contains(PosixFilePermission.GROUP_EXECUTE)
                    && !perms.contains(PosixFilePermission.OTHERS_READ)
                    && !perms.contains(PosixFilePermission.OTHERS_WRITE)
                    && !perms.contains(PosixFilePermission.OTHERS_EXECUTE);
        } catch (java.io.IOException e) {
            return false;
        } catch (UnsupportedOperationException e) {
            return true;
        }
    }

    /** True when a sealed (magic-prefixed) blob is present on disk. */
    public boolean sealedFilePresent() {
        try {
            return Files.isRegularFile(file) && hasMagic(Files.readAllBytes(file));
        } catch (Exception e) {
            return false;
        }
    }

    /** Path of the on-disk blob (diagnostics). */
    public Path path() {
        return file;
    }

    /** Marker recording that {@link #file} has transitioned to sealed custody (anti-downgrade). */
    Path sealedMarkerPath() {
        return file.resolveSibling(file.getFileName().toString() + ".sealed");
    }

    /**
     * Loads the secret bytes.
     *
     * <p>Once {@code <file>.sealed} exists, encountering unsealed bytes (missing {@link #MAGIC})
     * throws {@link SecurityException}. Before that marker exists, a legacy plaintext file is sealed
     * on first read only when the file is already owner-only.
     */
    public Optional<byte[]> load() {
        try {
            if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
                return Optional.empty();
            }
            byte[] wire = Files.readAllBytes(file);
            if (wire.length == 0) {
                return Optional.empty();
            }
            Path marker = sealedMarkerPath();
            if (!hasMagic(wire)) {
                if (Files.exists(marker, LinkOption.NOFOLLOW_LINKS)) {
                    throw new SecurityException("DaemonBoundSealedStore: unsealed plaintext downgrade refused for "
                            + purpose + " (" + file.getFileName() + ")");
                }
                OwnerOnlyFiles.restrictFileToOwner(file);
                if (!ownerOnly(file)) {
                    throw new SecurityException("DaemonBoundSealedStore: refusing an unsealed file that is not owner-only ("
                            + file.getFileName() + ")");
                }
                if (custodyAvailable()) {
                    try {
                        save(wire);
                    } catch (Exception ignored) {
                        // Best-effort migration when no prior .sealed marker existed.
                    }
                }
                return Optional.of(wire);
            }
            if (!custodyAvailable()) {
                return Optional.empty();
            }
            Optional<SecretKeySpec> keyOpt = loadExistingKey();
            if (keyOpt.isEmpty()) {
                return Optional.empty();
            }
            Optional<byte[]> opened = open(wire, keyOpt.get());
            if (opened.isPresent() && Files.notExists(marker, LinkOption.NOFOLLOW_LINKS)) {
                try {
                    OwnerOnlyFiles.writeAtomic(marker, "1\n".getBytes(StandardCharsets.US_ASCII));
                } catch (Exception ignored) {
                }
            }
            return opened;
        } catch (SecurityException | com.studioquack.sqs.secrets.os.SecretStoreUnavailableException ex) {
            throw ex;
        } catch (Exception e) {
            return Optional.empty();
        }
    }

    /**
     * Seals {@code plain} to disk under the OS-stored key (created on first use), bound to this
     * purpose + envId via AAD, and records the {@code <file>.sealed} anti-downgrade marker.
     *
     * @throws DaemonBoundCustodyException When OS custody is unavailable or seal fails
     */
    public void save(byte[] plain) throws DaemonBoundCustodyException {
        if (plain == null || plain.length == 0) {
            throw new DaemonBoundCustodyException("seal refused — empty payload");
        }
        if (!custodyAvailable()) {
            throw new DaemonBoundCustodyException(
                    "seal refused — no OS secret manager available for " + purpose);
        }
        try {
            SecretKeySpec key = resolveOrCreateKey();
            byte[] sealed = seal(plain, key);
            OwnerOnlyFiles.writeAtomic(file, sealed);
            OwnerOnlyFiles.writeAtomic(sealedMarkerPath(), "1\n".getBytes(StandardCharsets.US_ASCII));
        } catch (DaemonBoundCustodyException e) {
            throw e;
        } catch (Exception e) {
            throw new DaemonBoundCustodyException("seal failed for " + purpose + ": " + e.getMessage(), e);
        }
    }

    /** Deletes the blob and its {@code .sealed} marker (best-effort; re-enrol / uninstall flows). */
    public void clear() throws Exception {
        Files.deleteIfExists(file);
        Files.deleteIfExists(sealedMarkerPath());
    }

    // ---- crypto ---------------------------------------------------------------

    private byte[] seal(byte[] plain, SecretKeySpec key) throws Exception {
        byte[] nonce = new byte[NONCE_BYTES];
        RANDOM.nextBytes(nonce);
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.ENCRYPT_MODE, key, new GCMParameterSpec(TAG_BITS, nonce));
        cipher.updateAAD(aad());
        byte[] ct = cipher.doFinal(plain);
        byte[] out = new byte[MAGIC.length + NONCE_BYTES + ct.length];
        System.arraycopy(MAGIC, 0, out, 0, MAGIC.length);
        System.arraycopy(nonce, 0, out, MAGIC.length, NONCE_BYTES);
        System.arraycopy(ct, 0, out, MAGIC.length + NONCE_BYTES, ct.length);
        return out;
    }

    private Optional<byte[]> open(byte[] wire, SecretKeySpec key) {
        if (wire.length <= MAGIC.length + NONCE_BYTES) {
            return Optional.empty();
        }
        try {
            int nonceOff = MAGIC.length;
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, key,
                    new GCMParameterSpec(TAG_BITS, wire, nonceOff, NONCE_BYTES));
            cipher.updateAAD(aad());
            int ctOff = nonceOff + NONCE_BYTES;
            return Optional.of(cipher.doFinal(wire, ctOff, wire.length - ctOff));
        } catch (Exception e) {
            // Wrong key / wrong AAD / corrupt — fail closed.
            return Optional.empty();
        }
    }

    private byte[] aad() {
        // purpose NUL envId — binds the blob to its purpose and this engine.
        return (purpose + "\u0000" + envId).getBytes(StandardCharsets.UTF_8);
    }

    private boolean hasMagic(byte[] wire) {
        if (wire == null || wire.length < MAGIC.length) {
            return false;
        }
        for (int i = 0; i < MAGIC.length; i++) {
            if (wire[i] != MAGIC[i]) {
                return false;
            }
        }
        return true;
    }

    // ---- OS key custody ---------------------------------------------------------

    private String account() {
        return "daemon-bound-file-key:" + purpose;
    }

    private SecretKeySpec resolveOrCreateKey() throws DaemonBoundCustodyException {
        String service = namespace.secretService();
        String account = account();
        try {
            Optional<String> existing = osSecrets.get(service, account);
            if (existing.isPresent() && !existing.get().isBlank()) {
                byte[] raw = Base64.getDecoder().decode(existing.get().trim());
                if (raw.length != KEY_BYTES) {
                    throw new DaemonBoundCustodyException(
                            "stored " + purpose + " key is not a 32-byte AES key");
                }
                return new SecretKeySpec(raw, "AES");
            }
            byte[] raw = new byte[KEY_BYTES];
            RANDOM.nextBytes(raw);
            osSecrets.put(service, account, Base64.getEncoder().encodeToString(raw));
            return new SecretKeySpec(raw, "AES");
        } catch (DaemonBoundCustodyException e) {
            throw e;
        } catch (Exception e) {
            throw new DaemonBoundCustodyException(
                    "OS key custody failed for " + purpose + ": " + e.getMessage(), e);
        }
    }

    private Optional<SecretKeySpec> loadExistingKey() {
        try {
            Optional<String> existing = osSecrets.get(namespace.secretService(), account());
            if (existing.isEmpty() || existing.get().isBlank()) {
                return Optional.empty();
            }
            byte[] raw = Base64.getDecoder().decode(existing.get().trim());
            return raw.length == KEY_BYTES
                    ? Optional.of(new SecretKeySpec(raw, "AES"))
                    : Optional.empty();
        } catch (com.studioquack.sqs.secrets.os.SecretStoreUnavailableException ex) {
            throw ex;
        } catch (Exception e) {
            return Optional.empty();
        }
    }

    /** Custody failure for the daemon-bound store. */
    public static final class DaemonBoundCustodyException extends Exception {
        public DaemonBoundCustodyException(String message) {
            super(message);
        }

        public DaemonBoundCustodyException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
