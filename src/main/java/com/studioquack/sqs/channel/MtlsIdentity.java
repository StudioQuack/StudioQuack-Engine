package com.studioquack.sqs.channel;

import com.studioquack.sqs.secrets.OwnerOnlyFiles;
import com.studioquack.sqs.secrets.os.SecretStoreUnavailableException;
import lombok.extern.slf4j.Slf4j;
import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.jcajce.interfaces.MLDSAPrivateKey;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.operator.ContentSigner;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.bouncycastle.pkcs.PKCS10CertificationRequest;
import org.bouncycastle.pkcs.jcajce.JcaPKCS10CertificationRequestBuilder;

import javax.net.ssl.KeyManager;
import javax.net.ssl.TrustManager;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Security;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.Callable;

/**
 * Daemon-side per-host PKI material for the BE↔daemon mutual-TLS channel. The public half is the only thing
 * that leaves the host.
 */
@Slf4j
public final class MtlsIdentity {

    /**
     * RSA-4096 — same posture as the BE env CA + enrolment bearer hash.
     */
    private static final int RSA_KEY_SIZE = 4096;

    private static final String KEY_FILE = "identity.key";
    private static final String PUB_FILE = "identity.pub";
    private static final String LEAF_FILE = "cert.pem";
    private static final String CA_FILE = "ca.pem";

    private final Path mtlsDir;

    /**
     * Produces the keypair on FIRST USE rather than at construction. This bean is built by {@code ChannelConfig}
     * on the Spring main thread during context refresh, so anything it does eagerly runs before Tomcat binds and
     * before the health endpoint the installer polls can answer.
     */
    private final Callable<KeyPair> keyPairSource;
    private final Object keyLock = new Object();
    private volatile KeyPair keyPair;

    /**
     * Immutable atomic snapshot of the enrolled mTLS certificate bundle. Readers never observe a
     * torn rotation or a transiently null leaf certificate.
     */
    private record CertBundle(X509Certificate leafCert, X509Certificate[] chain,
                              X509Certificate caCert, String leafPem, String caPem) {
    }

    private volatile CertBundle current;

    private MtlsIdentity(Path mtlsDir, Callable<KeyPair> keyPairSource, String leafPem, String caPem) {
        this.mtlsDir = mtlsDir;
        this.keyPairSource = keyPairSource;
        this.current = parseInitialBundle(leafPem, caPem);
    }

    /**
     * Resolves the keypair once, blocking concurrent callers until it is ready.
     */
    private KeyPair keyPair() {
        KeyPair local = keyPair;
        if (local != null) {
            return local;
        }
        synchronized (keyLock) {
            if (keyPair == null) {
                try {
                    keyPair = keyPairSource.call();
                } catch (Exception e) {
                    throw new IllegalStateException(
                            "channel/mtls: identity keypair unavailable: " + e.getMessage(), e);
                }
            }
            return keyPair;
        }
    }

    private PrivateKey privateKey() {
        return keyPair().getPrivate();
    }

    private PublicKey publicKey() {
        return keyPair().getPublic();
    }

    /**
     * Prepares the identity directory and loads any persisted leaf + CA. The RSA-4096 keypair is bound but NOT
     * materialised here — see {@link #keyPairSource} for why construction must stay off the critical path.
     */
    public static MtlsIdentity loadOrCreate(Path dataDir) throws Exception {
        return loadOrCreate(dataDir, null, false);
    }

    /**
     * As {@link #loadOrCreate(Path)} but routes the private key's at-rest custody through {@code sealedKeyStore}
     * (daemon-bound AES-256-GCM; {@code null} = legacy plaintext PEM). Custody is required: a seal failure
     * does not write a plaintext key.
     */
    public static MtlsIdentity loadOrCreate(Path dataDir,
                                            com.studioquack.sqs.secrets.DaemonBoundSealedStore sealedKeyStore)
            throws Exception {
        return loadOrCreate(dataDir, sealedKeyStore, true);
    }

    /**
     * {@code requireCustody} false keeps the plaintext write when the OS secret manager cannot seal and no
     * sealed file is already present. {@code sealedKeyStore == null} is plaintext test mode.
     */
    public static MtlsIdentity loadOrCreate(Path dataDir,
                                            com.studioquack.sqs.secrets.DaemonBoundSealedStore sealedKeyStore,
                                            boolean requireCustody)
            throws Exception {
        Path dir = dataDir.resolve("mtls");
        Files.createDirectories(dir);
        Path keyPath = dir.resolve(KEY_FILE);

        Callable<KeyPair> source = Files.exists(keyPath)
                ? () -> loadKeyPair(keyPath, sealedKeyStore, requireCustody)
                : () -> createAndPersistKeyPair(dir, keyPath, sealedKeyStore, requireCustody);

        String leaf = readIfExists(dir.resolve(LEAF_FILE));
        String ca = readIfExists(dir.resolve(CA_FILE));
        return new MtlsIdentity(dir, source, leaf, ca);
    }

    /**
     * First-boot keygen. Bracketed by logs on purpose: this is the single slowest step in bringing a fresh daemon
     * up, and without a line before it a stall here is indistinguishable from a hang.
     */
    private static KeyPair createAndPersistKeyPair(Path dir, Path keyPath,
                                                   com.studioquack.sqs.secrets.DaemonBoundSealedStore sealed,
                                                   boolean requireCustody)
            throws Exception {
        // A fresh identity is ML-DSA-65 unless sqs.pki.pq-enabled is false.
        boolean pq = !"false".equalsIgnoreCase(System.getProperty("sqs.pki.pq-enabled", "true").trim());
        if (pq) {
            log.info("channel/mtls: generating ML-DSA-65 identity keypair");
        } else {
            log.info("channel/mtls: generating RSA-{} identity keypair (first boot; a 4096-bit prime "
                    + "search can take a while on a slow host)", RSA_KEY_SIZE);
        }
        long startNanos = System.nanoTime();
        KeyPair fresh = pq ? generateMlDsaKeyPair() : generateRsaKeyPair();
        persistPrivateKey(keyPath, fresh.getPrivate(), sealed, requireCustody);

        writeAtomic(dir.resolve(PUB_FILE), spkiPem(fresh.getPublic()).getBytes(StandardCharsets.UTF_8));
        log.info("channel/mtls: generated {} identity keypair at {} in {} ms",
                fresh.getPublic().getAlgorithm(), keyPath, (System.nanoTime() - startNanos) / 1_000_000L);
        return fresh;
    }

    /**
     * The daemon public key as a {@code -----BEGIN PUBLIC KEY-----} SubjectPublicKeyInfo PEM — the exact shape the
     * BE {@code enrol-mtls} endpoint consumes as its {@code csrPublicKey} field.
     */
    public String csrPublicKeyPem() {
        return spkiPem(publicKey());
    }

    /**
     * A standards-compliant PKCS#10 CSR (SHA256withRSA self-signed proof of possession) built with BouncyCastle.
     * Not consumed by the current BE endpoint (which takes the SPKI PEM above) but kept ready for a future
     * CSR-signature-validating BE.
     */
    public String pkcs10CsrPem(String envId) throws Exception {
        X500Name subject = new X500Name("CN=sqvm-daemon-" + (envId == null ? "" : envId));
        JcaPKCS10CertificationRequestBuilder builder =
                new JcaPKCS10CertificationRequestBuilder(subject, publicKey());
        String sigAlg = isMlDsa(privateKey()) ? "ML-DSA-65" : "SHA256withRSA";
        JcaContentSignerBuilder signerBuilder = new JcaContentSignerBuilder(sigAlg);
        if (sigAlg.startsWith("ML-DSA")) {
            ensureBc();
            signerBuilder.setProvider(BouncyCastleProvider.PROVIDER_NAME);
        }
        ContentSigner signer = signerBuilder.build(privateKey());
        PKCS10CertificationRequest csr = builder.build(signer);
        return pemWrap("CERTIFICATE REQUEST", csr.getEncoded());
    }

    /**
     * Persists the control-plane-signed leaf + env CA atomically after validating both PEMs and
     * matching the leaf's public key against the daemon's identity key, then swaps the immutable
     * in-memory bundle in one volatile write.
     */
    public synchronized void persistSignedBundle(String leafPemIn, String caPemIn) throws Exception {
        if (leafPemIn == null || leafPemIn.isBlank() || caPemIn == null || caPemIn.isBlank()) {
            throw new IllegalArgumentException("persistSignedBundle: empty leaf/ca PEM");
        }
        CertBundle validated = validateBundle(leafPemIn, caPemIn, publicKey());
        writeAtomic(mtlsDir.resolve(LEAF_FILE), leafPemIn.getBytes(StandardCharsets.UTF_8));
        writeAtomic(mtlsDir.resolve(CA_FILE), caPemIn.getBytes(StandardCharsets.UTF_8));
        this.current = validated;
        log.info("channel/mtls: persisted signed leaf + env CA (leaf expires {})",
                validated.leafCert().getNotAfter());
    }

    /**
     * True once both the leaf and the env CA are present — i.e. mTLS-ready.
     */
    public boolean isEnrolled() {
        CertBundle b = current;
        return b != null && b.leafPem() != null && b.caPem() != null && b.leafCert() != null;
    }

    /**
     * PEM of the current signed leaf, or {@code null} before enrolment.
     */
    public String leafPem() {
        CertBundle b = current;
        return b == null ? null : b.leafPem();
    }

    /**
     * Parsed current leaf, or {@code null} before enrolment. Feeds the reverse listener's
     * {@code RotatingKeyManager}: a renewed bundle installed by {@link #persistSignedBundle} is presented on the
     * next TLS handshake without a listener restart.
     */
    public X509Certificate leafCert() {
        CertBundle b = current;
        return b == null ? null : b.leafCert();
    }

    /**
     * Identity private key (stable across cert rotations — only the leaf rotates). Resolves the lazy keypair; safe
     * to call once enrolment has run (the key exists by then).
     */
    public PrivateKey identityPrivateKey() {
        return privateKey();
    }

    /**
     * PEM of the pinned env CA, or {@code null} before enrolment.
     */
    public String caPem() {
        CertBundle b = current;
        return b == null ? null : b.caPem();
    }

    /**
     * Leaf {@code NotAfter} as epoch-seconds, or 0 when no leaf is loaded.
     */
    public long leafExpiresAtEpochSecond() {
        CertBundle b = current;
        return b == null || b.leafCert() == null
                ? 0L : b.leafCert().getNotAfter().toInstant().getEpochSecond();
    }

    /**
     * True when the leaf should be re-issued: not enrolled yet, or remaining validity is below
     * {@code thresholdSeconds} (the hourly rotation check uses a &lt;30d threshold, matching the
     * control plane's {@code rotateLeafIfDue}).
     */
    public boolean rotationDue(long thresholdSeconds) {
        if (!isEnrolled()) {
            return true;
        }
        long remaining = leafExpiresAtEpochSecond() - Instant.now().getEpochSecond();
        return remaining < thresholdSeconds;
    }

    /**
     * KeyManagers presenting the leaf + private key as the client certificate, or {@code null} before enrolment
     * (caller falls back to bearer-only TLS).
     */
    public KeyManager[] keyManagers() throws Exception {
        CertBundle b = current;
        if (b == null || b.leafCert() == null || b.caPem() == null) {
            return null;
        }
        // Require BC PKCS12 so an ML-DSA private key stays signable.
        KeyStore ks = KeyStore.getInstance("PKCS12", bcCrypto());
        ks.load(null, null);
        char[] empty = new char[0];
        ks.setKeyEntry("leaf", privateKey(), empty, b.chain());
        // Consumed by BCJSSE contexts (ChannelTls, OverlayReverseListener): must be BCJSSE's own
        // key managers or an EC leaf is unselectable — see HybridTls.keyManagers.
        return com.studioquack.common.security.tls.HybridTls.keyManagers(ks, empty);
    }

    /**
     * TrustManagers pinning the env CA as the sole trust anchor, or {@code null} before enrolment. The daemon
     * rejects a control plane presenting any chain that does not terminate at this CA.
     */
    public TrustManager[] trustManagers() throws Exception {
        CertBundle b = current;
        if (b == null || b.caPem() == null) {
            return null;
        }
        X509Certificate ca = b.caCert() != null ? b.caCert() : decodeCert(b.caPem());
        // Require BC PKIX so an ML-DSA certificate passes path validation.
        KeyStore ts = KeyStore.getInstance("PKCS12", bcCrypto());
        ts.load(null, null);
        ts.setCertificateEntry("env-ca", ca);
        return com.studioquack.common.security.tls.HybridTls.trustManagers(ts);
    }

    // Internals ---------------------------------------------------------

    private static CertBundle parseInitialBundle(String leafPemIn, String caPemIn) {
        String cleanLeaf = (leafPemIn == null || leafPemIn.isBlank()) ? null : leafPemIn;
        String cleanCa = (caPemIn == null || caPemIn.isBlank()) ? null : caPemIn;
        if (cleanLeaf == null && cleanCa == null) {
            return null;
        }
        X509Certificate[] chain = null;
        X509Certificate leaf = null;
        if (cleanLeaf != null) {
            try {
                chain = decodeChain(cleanLeaf);
                leaf = chain[0];
            } catch (Exception ex) {
                throw new IllegalStateException(
                        "channel/mtls: persisted leaf failed to parse: " + ex, ex);
            }
        }
        X509Certificate ca = null;
        if (cleanCa != null) {
            try {
                ca = decodeCert(cleanCa);
            } catch (Exception ex) {
                throw new IllegalStateException(
                        "channel/mtls: persisted CA failed to parse: " + ex, ex);
            }
        }
        return new CertBundle(leaf, chain, ca, cleanLeaf, cleanCa);
    }

    private static CertBundle validateBundle(String leafPemIn, String caPemIn, PublicKey expectedPub)
            throws Exception {
        X509Certificate[] chain = decodeChain(leafPemIn);
        X509Certificate leaf = chain[0];
        X509Certificate ca = decodeCert(caPemIn);
        if (expectedPub != null && !Arrays.equals(leaf.getPublicKey().getEncoded(), expectedPub.getEncoded())) {
            throw new IllegalArgumentException(
                    "persistSignedBundle: leaf certificate public key does not match daemon identity key");
        }
        return new CertBundle(leaf, chain, ca, leafPemIn, caPemIn);
    }

    private static KeyPair generateRsaKeyPair() throws Exception {
        KeyPairGenerator gen = KeyPairGenerator.getInstance("RSA");
        gen.initialize(RSA_KEY_SIZE);
        return gen.generateKeyPair();
    }

    private static KeyPair generateMlDsaKeyPair() throws Exception {
        ensureBc();
        KeyPairGenerator gen = KeyPairGenerator.getInstance("ML-DSA-65", BouncyCastleProvider.PROVIDER_NAME);
        return gen.generateKeyPair();
    }

    private static void ensureBc() {
        if (Security.getProvider(BouncyCastleProvider.PROVIDER_NAME) == null) {
            Security.addProvider(new BouncyCastleProvider());
        }
    }

    private static boolean isMlDsa(PrivateKey key) {
        String alg = key == null || key.getAlgorithm() == null ? "" : key.getAlgorithm().toUpperCase();
        return alg.contains("ML-DSA") || alg.contains("MLDSA");
    }

    private static KeyPair loadKeyPair(Path keyPath,
                                       com.studioquack.sqs.secrets.DaemonBoundSealedStore sealed,
                                       boolean requireCustody)
            throws Exception {
        byte[] raw;
        if (sealed != null) {
            if (requireCustody && !sealed.custodyAvailable()) {
                throw new SecretStoreUnavailableException(
                        "channel/mtls: OS custody is required but unavailable");
            }
            // Sealed blob: opened with the OS-held key + AAD (wrong engine ⇒ empty).
            // Plaintext PEM: passed through verbatim. An existing file that will not open is
            // fail-closed — never silently regenerate under a signed leaf that pins the old key.
            raw = sealed.load().orElseThrow(() -> new IllegalStateException(
                    "channel/mtls: identity key present at " + keyPath + " but could not be opened "
                            + "(daemon-bound custody unavailable, or the blob belongs to another "
                            + "engine) — refusing to improvise"));
            if (!sealedMaterial(sealed, keyPath)) {
                migrateKeyIfPlaintext(keyPath, sealed, raw, requireCustody);
            }
        } else {
            raw = Files.readAllBytes(keyPath);
        }
        String pem = new String(raw, StandardCharsets.UTF_8);
        byte[] der = Base64.getMimeDecoder().decode(stripPem(pem));
        PKCS8EncodedKeySpec spec = new PKCS8EncodedKeySpec(der);
        try {
            PrivateKey priv = KeyFactory.getInstance("RSA").generatePrivate(spec);
            java.security.interfaces.RSAPrivateCrtKey crt = (java.security.interfaces.RSAPrivateCrtKey) priv;
            PublicKey pub = KeyFactory.getInstance("RSA").generatePublic(
                    new java.security.spec.RSAPublicKeySpec(crt.getModulus(), crt.getPublicExponent()));
            return new KeyPair(pub, priv);
        } catch (GeneralSecurityException | ClassCastException notRsa) {
            ensureBc();
            PrivateKey priv = KeyFactory.getInstance("ML-DSA-65", BouncyCastleProvider.PROVIDER_NAME)
                    .generatePrivate(spec);
            PublicKey pub = priv instanceof MLDSAPrivateKey mldsa ? mldsa.getPublicKey() : null;
            if (pub == null) {
                throw new IllegalStateException("channel/mtls: ML-DSA identity key has no public half");
            }
            return new KeyPair(pub, priv);
        }
    }

    /**
     * One-time, idempotent migration: a legacy plaintext PEM that just loaded is re-sealed in place. Best-effort —
     * a custody hiccup must never break a key load that already succeeded.
     */
    private static void migrateKeyIfPlaintext(Path keyPath,
                                              com.studioquack.sqs.secrets.DaemonBoundSealedStore sealed,
                                              byte[] rawPem,
                                              boolean requireCustody) throws Exception {
        if (sealed.sealedFilePresent() || !sealed.custodyAvailable()) {
            return;
        }
        try {
            sealed.save(rawPem);
            log.info("channel/mtls: migrated identity private key to daemon-bound sealed custody ({})",
                    keyPath.getFileName());
        } catch (Exception ex) {
            if (requireCustody || sealedMaterial(sealed, keyPath)) {
                throw new SecretStoreUnavailableException(
                        "channel/mtls: identity key could not be sealed", ex);
            }
            log.warn("channel/mtls: identity-key re-seal skipped ({}) — plaintext 0600 custody kept "
                    + "for now", ex.getMessage());
        }
    }

    private static void persistPrivateKey(Path keyPath, PrivateKey key,
                                          com.studioquack.sqs.secrets.DaemonBoundSealedStore sealed,
                                          boolean requireCustody)
            throws Exception {
        byte[] pemBytes = pemWrap("PRIVATE KEY", key.getEncoded()).getBytes(StandardCharsets.UTF_8);
        if (sealed != null) {
            try {
                sealed.save(pemBytes);
                return;
            } catch (com.studioquack.sqs.secrets.DaemonBoundSealedStore.DaemonBoundCustodyException ex) {
                if (requireCustody || sealedMaterial(sealed, keyPath)) {
                    throw new SecretStoreUnavailableException(
                            "channel/mtls: OS custody unavailable for the identity key", ex);
                }
                log.warn("channel/mtls: OS custody unavailable for the identity key ({}) — "
                        + "falling back to plaintext 0600 custody", ex.getMessage());
            }
        }
        writeAtomic(keyPath, pemBytes);
        try {
            Files.setPosixFilePermissions(keyPath, java.nio.file.attribute.PosixFilePermissions.fromString("rw-------"));
        } catch (UnsupportedOperationException ignored) {
            // Non-POSIX filesystem (Windows) — ACLs handled by the installer.
        }
    }

    private static String spkiPem(PublicKey pub) {
        return pemWrap("PUBLIC KEY", pub.getEncoded());
    }

    private static java.security.Provider bcCrypto() {
        java.security.Provider provider =
                com.studioquack.common.security.tls.HybridTls.cryptoProvider();
        return provider != null ? provider : new BouncyCastleProvider();
    }

    private static X509Certificate decodeCert(String pem) throws Exception {
        byte[] der = Base64.getMimeDecoder().decode(stripPem(pem));
        // Require the BC X.509 factory so an ML-DSA certificate decodes with a BC key.
        CertificateFactory cf = CertificateFactory.getInstance("X.509", bcCrypto());
        return (X509Certificate) cf.generateCertificate(new ByteArrayInputStream(der));
    }

    private static X509Certificate[] decodeChain(String pem) throws Exception {
        if (pem == null || pem.isBlank()) {
            throw new IllegalArgumentException("empty certificate PEM");
        }
        CertificateFactory cf = CertificateFactory.getInstance("X.509", bcCrypto());
        Collection<? extends Certificate> certs =
                cf.generateCertificates(new ByteArrayInputStream(pem.getBytes(StandardCharsets.US_ASCII)));
        List<X509Certificate> out = new ArrayList<>();
        for (Certificate c : certs) {
            if (c instanceof X509Certificate x) {
                out.add(x);
            }
        }
        if (out.isEmpty()) {
            out.add(decodeCert(pem));
        }
        return out.toArray(X509Certificate[]::new);
    }

    private static String pemWrap(String type, byte[] der) {
        String b64 = Base64.getMimeEncoder(64, new byte[]{'\n'}).encodeToString(der);
        return "-----BEGIN " + type + "-----\n" + b64 + "\n-----END " + type + "-----\n";
    }

    private static boolean sealedMaterial(com.studioquack.sqs.secrets.DaemonBoundSealedStore sealed,
                                          Path keyPath) {
        if (sealed != null && sealed.sealedFilePresent()) {
            return true;
        }
        if (keyPath == null) {
            return false;
        }
        return Files.exists(keyPath.resolveSibling(keyPath.getFileName().toString() + ".sealed"));
    }

    private static String stripPem(String pem) {
        return pem.replaceAll("-----[A-Z ]+-----", "").replaceAll("\\s", "");
    }

    private static String readIfExists(Path path) throws Exception {
        return Files.exists(path) ? Files.readString(path) : null;
    }

    private static void writeAtomic(Path path, byte[] data) throws Exception {
        OwnerOnlyFiles.writeAtomic(path, data);
    }
}
