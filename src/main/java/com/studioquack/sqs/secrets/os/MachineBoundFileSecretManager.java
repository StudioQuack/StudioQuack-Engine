package com.studioquack.sqs.secrets.os;

import com.studioquack.sqs.secrets.OwnerOnlyFiles;
import lombok.extern.slf4j.Slf4j;

import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.Optional;
import java.util.Properties;

/**
 * Production reboot-persistent {@link OsSecretManager} for headless Linux hosts: a sealed store
 * file under the daemon data dir, unlocked by a machine-bound key re-derived at every boot
 * ({@link MachineBoundKeySource}).
 *
 * <p>Supports dual-version lazy migration: new entries are sealed under the v2 key with prefix
 * {@code "mb2:"}, while pre-upgrade unprefixed v1 entries continue decrypting seamlessly and are
 * opportunistically re-encrypted to {@code "mb2:"} on store writes.
 */
@Slf4j
public class MachineBoundFileSecretManager implements OsSecretManager {

    /** Store file name under {@code <dataDir>/secrets/}. */
    static final String STORE_RELATIVE_PATH = "secrets/machine-bound-store.properties";

    /** Prefix identifying ciphertexts sealed with the v2 key and v2 AAD. */
    static final String V2_PREFIX = "mb2:";

    private static final int IV_BYTES = 12;
    private static final int TAG_BITS = 128;
    private static final SecureRandom RANDOM = new SecureRandom();

    private final SecretKeySpec v2Key;
    private final SecretKeySpec v1Key;
    private final Path file;
    /** Cleared after a successful v1-to-v2 migration so legacy seals are not opened again. */
    private volatile boolean acceptLegacyV1 = true;

    /** Overload defaulting {@code dataDir} to {@code ./data} when omitted by legacy callers. */
    public MachineBoundFileSecretManager(String servicePrefix) {
        this(Path.of("./data"), servicePrefix);
    }

    /**
     * {@link #available} is {@code false} when this host has no usable machine identity.
     *
     * @param dataDir Daemon data dir ({@code sqs.secrets.os.data-dir})
     * @param servicePrefix Custody namespace; feeds the HKDF {@code info} so two namespaced
     * deployments on one host seal with distinct keys
     */
    public MachineBoundFileSecretManager(Path dataDir, String servicePrefix) {
        Path effectiveDataDir = dataDir == null ? Path.of("./data") : dataDir;
        SecretKeySpec legacy = MachineBoundKeySource.derive(servicePrefix).orElse(null);
        SecretKeySpec current;
        try {
            current = MachineBoundKeySource.deriveV2(effectiveDataDir, servicePrefix).orElse(null);
        } catch (SecretStoreUnavailableException unavailable) {
            current = null;
            legacy = null;
        }
        this.v2Key = current;
        this.v1Key = current == null ? null : legacy;
        this.file = effectiveDataDir.resolve(STORE_RELATIVE_PATH);
    }

    /** Test seam: explicit key + explicit store file, no host identity involved. */
    MachineBoundFileSecretManager(SecretKeySpec key, Path storeFile) {
        this(key, key, storeFile);
    }

    /** Test seam: distinct v2 and v1 keys over an explicit store file for lazy-migration verification. */
    MachineBoundFileSecretManager(SecretKeySpec v2Key, SecretKeySpec v1Key, Path storeFile) {
        this.v2Key = v2Key;
        this.v1Key = v1Key;
        this.file = storeFile;
    }

    @Override
    public boolean available() {
        return v2Key != null || v1Key != null;
    }

    @Override
    public String name() {
        return "machine-file";
    }

    /** Properties key for an entry. */
    private static String key(String service, String account) {
        return service + "|" + account;
    }

    /** Legacy v1 per-entry AAD — matches pre-upgrade wire bytes byte-for-byte. */
    private static byte[] aadV1(String service, String account) {
        return ("mb1\u0000" + service + "\u0000" + account).getBytes(StandardCharsets.UTF_8);
    }

    /** Version 2 per-entry AAD — binds each v2 sealed value to its version and entry name. */
    private static byte[] aadV2(String service, String account) {
        return ("mb2\u0000" + service + "\u0000" + account).getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public synchronized Optional<String> get(String service, String account) {
        String sealed = load().getProperty(key(service, account));
        if (sealed == null) {
            return Optional.empty();
        }
        Optional<String> opened = decryptEntry(service, account, sealed);
        if (opened.isPresent() && !sealed.trim().startsWith(V2_PREFIX)) {
            migrateStoreToV2();
        }
        return opened;
    }

    private void migrateStoreToV2() {
        if (v2Key == null) {
            return;
        }
        try {
            Properties p = load();
            migrateLegacyEntriesInMemory(p);
            save(p);
            boolean legacyLeft = false;
            for (String name : p.stringPropertyNames()) {
                String raw = p.getProperty(name);
                if (raw != null && !raw.trim().startsWith(V2_PREFIX)) {
                    legacyLeft = true;
                    break;
                }
            }
            if (!legacyLeft) {
                acceptLegacyV1 = false;
            }
        } catch (Exception e) {
            throw new SecretStoreUnavailableException("machine-file: legacy migration failed", e);
        }
    }

    private Optional<String> decryptEntry(String service, String account, String sealed) {
        try {
            String trimmed = sealed.trim();
            boolean isV2 = trimmed.startsWith(V2_PREFIX);
            SecretKeySpec openKey = isV2 ? v2Key : v1Key;
            if (!isV2 && !acceptLegacyV1) {
                throw new SecretStoreUnavailableException(
                        "machine-file: legacy entry is no longer accepted " + service + "/" + account);
            }
            if (openKey == null) {
                throw new SecretStoreUnavailableException(
                        "machine-file: no key available to open entry " + service + "/" + account);
            }
            String b64 = isV2 ? trimmed.substring(V2_PREFIX.length()) : trimmed;
            byte[] wire = Base64.getDecoder().decode(b64);
            if (wire.length <= IV_BYTES) {
                throw new SecretStoreUnavailableException(
                        "machine-file: entry is truncated " + service + "/" + account);
            }
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, openKey, new GCMParameterSpec(TAG_BITS, wire, 0, IV_BYTES));
            cipher.updateAAD(isV2 ? aadV2(service, account) : aadV1(service, account));
            byte[] plain = cipher.doFinal(wire, IV_BYTES, wire.length - IV_BYTES);
            return Optional.of(new String(plain, StandardCharsets.UTF_8));
        } catch (SecretStoreUnavailableException e) {
            throw e;
        } catch (Exception e) {
            throw new SecretStoreUnavailableException(
                    "machine-file: entry could not be opened " + service + "/" + account, e);
        }
    }

    @Override
    public synchronized void put(String service, String account, String secret) {
        if (!available()) {
            throw new OsSecretException("machine-file: secret store is not available on this host");
        }
        Properties p = load();
        try {
            migrateLegacyEntriesInMemory(p);
            p.setProperty(key(service, account), sealEntry(service, account, secret));
            save(p);
        } catch (OsSecretException e) {
            throw e;
        } catch (Exception e) {
            throw new OsSecretException("machine-file: failed to seal entry " + service + "/" + account, e);
        }
    }

    private String sealEntry(String service, String account, String secret) throws Exception {
        // A current key seals version 2. A manager that only holds the legacy key can still
        // write the old wire format so an existing store can be opened and upgraded.
        boolean useV2 = v2Key != null;
        SecretKeySpec sealKey = useV2 ? v2Key : v1Key;
        if (sealKey == null) {
            throw new SecretStoreUnavailableException("machine-file: no key available to seal an entry");
        }
        byte[] iv = new byte[IV_BYTES];
        RANDOM.nextBytes(iv);
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.ENCRYPT_MODE, sealKey, new GCMParameterSpec(TAG_BITS, iv));
        cipher.updateAAD(useV2 ? aadV2(service, account) : aadV1(service, account));
        byte[] ct = cipher.doFinal(secret.getBytes(StandardCharsets.UTF_8));
        byte[] wire = new byte[iv.length + ct.length];
        System.arraycopy(iv, 0, wire, 0, iv.length);
        System.arraycopy(ct, 0, wire, iv.length, ct.length);
        String encoded = Base64.getEncoder().encodeToString(wire);
        return useV2 ? V2_PREFIX + encoded : encoded;
    }

    /** Opportunistically upgrades legacy v1 entries to v2 whenever the store is saved. */
    private void migrateLegacyEntriesInMemory(Properties p) throws Exception {
        if (v2Key == null || v1Key == null) {
            return;
        }
        for (String propName : p.stringPropertyNames()) {
            String rawVal = p.getProperty(propName);
            if (rawVal == null || rawVal.trim().startsWith(V2_PREFIX)) {
                continue;
            }
            int sep = propName.indexOf('|');
            if (sep <= 0 || sep >= propName.length() - 1) {
                continue;
            }
            String svc = propName.substring(0, sep);
            String acct = propName.substring(sep + 1);
            Optional<String> plain = decryptEntry(svc, acct, rawVal);
            if (plain.isPresent()) {
                p.setProperty(propName, sealEntry(svc, acct, plain.get()));
            }
        }
    }

    @Override
    public synchronized boolean delete(String service, String account) {
        Properties p = load();
        boolean existed = p.remove(key(service, account)) != null;
        if (existed) {
            save(p);
        }
        return existed;
    }

    /**
     * Reads and parses the store file. Returns empty {@link Properties} ONLY when {@link #file} does
     * not exist yet; rethrows on any I/O or format error when {@link #file} exists so {@link #put}
     * and {@link #delete} can never overwrite an unreadable store with an empty one.
     */
    private Properties load() {
        Properties p = new Properties();
        if (Files.notExists(file, LinkOption.NOFOLLOW_LINKS)) {
            return p;
        }
        if (Files.isSymbolicLink(file) || !Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
            throw new SecretStoreUnavailableException(
                    "machine-file: store path is not a regular non-symlink file: " + file);
        }
        try {
            byte[] raw = Files.readAllBytes(file);
            for (byte b : raw) {
                int c = b & 0xff;
                if (c == 0 || (c < 0x09) || (c > 0x0d && c < 0x20)) {
                    throw new SecretStoreUnavailableException(
                            "machine-file: existing secret store is not a properties file: " + file);
                }
            }
            p.load(new ByteArrayInputStream(raw));
            return p;
        } catch (SecretStoreUnavailableException e) {
            throw e;
        } catch (IOException | IllegalArgumentException e) {
            throw new SecretStoreUnavailableException(
                    "machine-file: could not read existing secret store " + file, e);
        }
    }

    /** Serialises and atomically replaces the store file with {@code 0600} / owner-only permissions. */
    private void save(Properties p) {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            p.store(baos, "sqs machine-bound secret store (per-entry AES-256-GCM)");
            OwnerOnlyFiles.writeAtomic(file, baos.toByteArray());
        } catch (Exception e) {
            throw new OsSecretException("machine-file: failed to persist store " + file, e);
        }
    }
}
