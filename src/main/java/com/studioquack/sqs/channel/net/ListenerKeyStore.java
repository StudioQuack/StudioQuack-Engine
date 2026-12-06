package com.studioquack.sqs.channel.net;

import com.studioquack.sqs.secrets.DaemonBoundSealedStore;
import com.studioquack.sqs.secrets.OwnerOnlyFiles;
import com.studioquack.sqs.secrets.os.SecretStoreUnavailableException;
import lombok.extern.slf4j.Slf4j;
import org.bouncycastle.asn1.pkcs.PKCSObjectIdentifiers;
import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.ExtensionsGenerator;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.jcajce.interfaces.MLDSAPrivateKey;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.operator.ContentSigner;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.bouncycastle.pkcs.PKCS10CertificationRequest;
import org.bouncycastle.pkcs.jcajce.JcaPKCS10CertificationRequestBuilder;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Security;
import java.security.cert.X509Certificate;
import java.security.spec.ECGenParameterSpec;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Base64;

/**
 * Daemon-held EC P-256 keypair for the:8443 listener. The private key is sealed under
 * {@code <dataDir>/net/listener.key}; the CSR (CN + DNS SAN {@code env-<envId>}) rides handshake v2; the
 * BE-issued leaf is held in memory after each handshake.
 */
@Slf4j
public final class ListenerKeyStore {

    static final String KEY_FILE = "listener.key";
    static final String PUB_FILE = "listener.pub";

    private final PrivateKey privateKey;
    private final java.security.PublicKey publicKey;
    private volatile X509Certificate leaf;

    private ListenerKeyStore(KeyPair pair) {
        this.privateKey = pair.getPrivate();
        this.publicKey = pair.getPublic();
    }

    /**
     * Test seam: a store around an externally generated pair (no file I/O).
     */
    static ListenerKeyStore of(KeyPair pair) {
        return new ListenerKeyStore(pair);
    }

    /**
     * Loads the sealed (or legacy plaintext PKCS#8) key, or generates a new P-256 pair. {@code sealed} may be
     * {@code null} — then the file is 0600 PKCS#8 PEM (tests / no OS store). Custody is required.
     */
    public static ListenerKeyStore loadOrCreate(Path dataDir, String envId,
                                                DaemonBoundSealedStore sealed) throws Exception {
        return loadOrCreate(dataDir, envId, sealed, true);
    }

    /**
     * As {@link #loadOrCreate(Path, String, DaemonBoundSealedStore)}. {@code requireCustody} false keeps a
     * plaintext key when a sealed store is configured but the OS secret manager cannot seal. A sealed
     * file on disk is never replaced with plaintext, and an unreadable sealed key is never regenerated.
     */
    public static ListenerKeyStore loadOrCreate(Path dataDir, String envId,
                                                DaemonBoundSealedStore sealed,
                                                boolean requireCustody) throws Exception {
        Path dir = dataDir.resolve("net");
        OwnerOnlyFiles.ensureOwnerOnlyDir(dir);
        Path keyPath = dir.resolve(KEY_FILE);
        KeyPair pair = load(keyPath, dir.resolve(PUB_FILE), sealed, requireCustody);
        if (pair == null) {
            pair = generate();
            persist(keyPath, dir.resolve(PUB_FILE), sealed, pair, requireCustody);
            log.info("channel/net: generated listener {} identity at {}",
                    pair.getPublic().getAlgorithm(), keyPath);
        }
        return new ListenerKeyStore(pair);
    }

    public PrivateKey privateKey() {
        return privateKey;
    }

    public X509Certificate leaf() {
        return leaf;
    }

    public void installLeaf(X509Certificate cert) {
        this.leaf = cert;
    }

    /**
     * PKCS#10 CSR: CN={@code hostname}, DNS SAN={@code hostname}.
     */
    public String csrPem(String hostname) throws Exception {
        String cn = hostname == null || hostname.isBlank() ? "env-unknown" : hostname.trim();
        X500Name subject = new X500Name("CN=" + cn);
        JcaPKCS10CertificationRequestBuilder builder =
                new JcaPKCS10CertificationRequestBuilder(subject, publicKey);
        // PKCS#10 has no addExtension — SAN rides the extensionRequest attribute.
        ExtensionsGenerator extGen = new ExtensionsGenerator();
        extGen.addExtension(Extension.subjectAlternativeName, false,
                new GeneralNames(new GeneralName(GeneralName.dNSName, cn)));
        builder.addAttribute(PKCSObjectIdentifiers.pkcs_9_at_extensionRequest, extGen.generate());
        String sigAlg = csrSignatureAlgorithm();
        JcaContentSignerBuilder signerBuilder = new JcaContentSignerBuilder(sigAlg);
        if (sigAlg.startsWith("ML-DSA")) {
            signerBuilder.setProvider(BouncyCastleProvider.PROVIDER_NAME);
        }
        ContentSigner signer = signerBuilder.build(privateKey);
        PKCS10CertificationRequest csr = builder.build(signer);
        return pemWrap("CERTIFICATE REQUEST", csr.getEncoded());
    }

    private static KeyPair generate() throws Exception {
        if (!Boolean.parseBoolean(System.getProperty("sqs.pki.ec-legacy", "false"))) {
            return generateMlDsa();
        }
        KeyPairGenerator kpg = KeyPairGenerator.getInstance("EC");
        kpg.initialize(new ECGenParameterSpec("secp256r1"), new SecureRandom());
        return kpg.generateKeyPair();
    }

    private static KeyPair generateMlDsa() throws Exception {
        ensureBc();
        KeyPairGenerator kpg = KeyPairGenerator.getInstance("ML-DSA-65", BouncyCastleProvider.PROVIDER_NAME);
        return kpg.generateKeyPair();
    }

    private String csrSignatureAlgorithm() {
        String alg = privateKey.getAlgorithm() == null ? "" : privateKey.getAlgorithm().toUpperCase();
        if (alg.contains("ML-DSA") || alg.contains("MLDSA")) {
            ensureBc();
            return "ML-DSA-65";
        }
        if (alg.contains("RSA")) {
            return "SHA256withRSA";
        }
        return "SHA256withECDSA";
    }

    private static void ensureBc() {
        if (Security.getProvider(BouncyCastleProvider.PROVIDER_NAME) == null) {
            Security.addProvider(new BouncyCastleProvider());
        }
    }

    private static KeyPair load(Path keyPath, Path pubPath, DaemonBoundSealedStore sealed,
                                boolean requireCustody) {
        boolean sealedOnDisk = sealedMaterial(sealed, keyPath);
        try {
            if (sealed != null && requireCustody && !sealed.custodyAvailable()) {
                throw new SecretStoreUnavailableException(
                        "channel/net: OS custody is required but unavailable");
            }
            byte[] pkcs8 = null;
            if (sealed != null) {
                pkcs8 = sealed.load().orElse(null);
            }
            if ((pkcs8 == null || pkcs8.length == 0) && sealedOnDisk) {
                throw new SecretStoreUnavailableException(
                        "channel/net: sealed listener key could not be opened");
            }
            if ((pkcs8 == null || pkcs8.length == 0) && !sealedOnDisk && Files.isRegularFile(keyPath)
                    && (sealed == null || !requireCustody)) {
                pkcs8 = decodePemOrDer(Files.readAllBytes(keyPath));
            }
            if (pkcs8 == null || pkcs8.length == 0 || !Files.isRegularFile(pubPath)) {
                return null;
            }
            byte[] spki = decodePemOrDer(Files.readAllBytes(pubPath));
            return keysFromPkcs8(pkcs8, spki);
        } catch (SecretStoreUnavailableException | SecurityException ex) {
            throw ex;
        } catch (Exception ex) {
            if (sealedOnDisk || (sealed != null && requireCustody)) {
                throw new SecretStoreUnavailableException(
                        "channel/net: listener key could not be opened", ex);
            }
            log.warn("channel/net: listener key load failed ({}) — generating a new pair", ex.toString());
            return null;
        }
    }

    private static void persist(Path keyPath, Path pubPath, DaemonBoundSealedStore sealed, KeyPair pair,
                                boolean requireCustody) throws Exception {
        byte[] pkcs8 = pair.getPrivate().getEncoded();
        OwnerOnlyFiles.writeAtomic(pubPath,
                pemWrap("PUBLIC KEY", pair.getPublic().getEncoded()).getBytes(StandardCharsets.US_ASCII));
        if (sealed != null) {
            try {
                sealed.save(pkcs8);
                return;
            } catch (SecretStoreUnavailableException ex) {
                throw ex;
            } catch (Exception ex) {
                if (requireCustody || sealedMaterial(sealed, keyPath)) {
                    throw new SecretStoreUnavailableException(
                            "channel/net: listener key could not be sealed", ex);
                }
                log.warn("channel/net: listener key seal failed ({}); writing 0600 PEM fallback",
                        ex.toString());
            }
        }
        byte[] pem = pemWrap("PRIVATE KEY", pkcs8).getBytes(StandardCharsets.US_ASCII);
        OwnerOnlyFiles.writeAtomic(keyPath, pem);
    }

    /**
     * True when a sealed blob or the {@code listener.key.sealed} marker is already on disk.
     */
    private static boolean sealedMaterial(DaemonBoundSealedStore sealed, Path keyPath) {
        if (sealed != null && sealed.sealedFilePresent()) {
            return true;
        }
        if (keyPath == null) {
            return false;
        }
        Path marker = keyPath.resolveSibling(keyPath.getFileName().toString() + ".sealed");
        return Files.exists(marker);
    }

    private static KeyPair keysFromPkcs8(byte[] pkcs8, byte[] spki) throws Exception {
        PKCS8EncodedKeySpec privateSpec = new PKCS8EncodedKeySpec(pkcs8);
        java.security.spec.X509EncodedKeySpec publicSpec = new java.security.spec.X509EncodedKeySpec(spki);
        for (String alg : new String[]{"EC", "RSA"}) {
            try {
                KeyFactory kf = KeyFactory.getInstance(alg);
                PrivateKey priv = kf.generatePrivate(privateSpec);
                PublicKey pub = kf.generatePublic(publicSpec);
                return new KeyPair(pub, priv);
            } catch (GeneralSecurityException ignored) {
                // Try the next algorithm. An EC keystore must keep loading after ML-DSA support lands.
            }
        }
        ensureBc();
        KeyFactory kf = KeyFactory.getInstance("ML-DSA-65", BouncyCastleProvider.PROVIDER_NAME);
        PrivateKey priv = kf.generatePrivate(privateSpec);
        PublicKey pub = priv instanceof MLDSAPrivateKey mldsa && mldsa.getPublicKey() != null
                ? mldsa.getPublicKey()
                : kf.generatePublic(publicSpec);
        return new KeyPair(pub, priv);
    }

    static String pemWrap(String type, byte[] der) {
        String b64 = Base64.getMimeEncoder(64, new byte[]{'\n'}).encodeToString(der);
        return "-----BEGIN " + type + "-----\n" + b64 + "\n-----END " + type + "-----\n";
    }

    private static byte[] decodePemOrDer(byte[] raw) {
        String s = new String(raw, StandardCharsets.US_ASCII);
        int begin = s.indexOf("-----BEGIN");
        if (begin < 0) {
            return raw;
        }
        int start = s.indexOf('\n', begin);
        int end = s.indexOf("-----END");
        if (start < 0 || end < 0) {
            return raw;
        }
        String b64 = s.substring(start, end).replaceAll("\\s", "");
        return Base64.getDecoder().decode(b64);
    }
}
