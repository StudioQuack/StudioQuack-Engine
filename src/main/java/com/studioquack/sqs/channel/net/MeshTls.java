package com.studioquack.sqs.channel.net;

import com.studioquack.common.security.tls.HybridTls;

import javax.naming.InvalidNameException;
import javax.naming.ldap.LdapName;
import javax.naming.ldap.Rdn;
import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509ExtendedTrustManager;
import javax.security.auth.x500.X500Principal;
import java.io.ByteArrayInputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.List;
import java.util.Locale;

/**
 * Mesh-CA TLS for overlay legs: cert pin + hostname check, then {@link HybridTls} (BCJSSE,
 * {@code X25519MLKEM768} first, classic fallback). SunJSSE is not used for these contexts.
 */
public final class MeshTls {

    /**
     * IANA / BCJSSE name for the TLS 1.3 hybrid key-exchange group.
     */
    public static final String HYBRID_GROUP = HybridTls.HYBRID_GROUP;

    private MeshTls() {
    }

    /**
     * Groups offered on sockets we configure.
     */
    public static String[] offeredGroups() {
        return HybridTls.NAMED_GROUPS.clone();
    }

    /**
     * Server SSLContext: our leaf + key, optional client-trust store. {@code clientTrust} {@code null} → no
     * client-auth trust managers (plain TLS).
     */
    public static SSLContext serverContext(PrivateKey key, X509Certificate leaf,
                                           TrustManager[] clientTrust) throws Exception {
        KeyStore ks = KeyStore.getInstance("PKCS12");
        ks.load(null, null);
        char[] pw = "mesh".toCharArray();
        ks.setKeyEntry("listener", key, pw, new Certificate[]{leaf});
        // BCJSSE's own key managers — a SunJSSE key manager cannot present this EC leaf
        // (handshake_failure(40) on every peer call); see HybridTls.keyManagers.
        return HybridTls.newContext(HybridTls.keyManagers(ks, pw), clientTrust);
    }

    /**
     * Production {@code:8443} server context backed by the daemon's {@link ListenerKeyStore}. Unlike the
     * fixed-leaf variant above, the key manager re-reads the store on every TLS handshake, so a listener leaf
     * renewed by the periodic re-handshake (24-h TTL, re-signed by the BE on every handshake) is presented
     * immediately — no listener restart and no dropped in-flight peer call.
     */
    public static SSLContext serverContext(ListenerKeyStore keys,
                                           TrustManager[] clientTrust) {
        return HybridTls.newContext(new KeyManager[]{
                new com.studioquack.common.security.tls.RotatingKeyManager(
                        keys::leaf, keys::privateKey)}, clientTrust);
    }

    /**
     * Client SSLContext that trusts ONLY {@code caPem} and checks the peer leaf CN/SAN against
     * {@code expectedHostname} (e.g. {@code env-<envId>}). Default HTTPS endpoint identification is disabled — the
     * pin + name check are the identity, because we dial by overlay IP.
     */
    public static SSLContext peerClientContext(String caPem, String expectedHostname) throws Exception {
        return peerClientContext(caPem, expectedHostname, null);
    }

    /**
     * As {@link #peerClientContext(String, String)} but presents {@code keyManagers} as the client
     * certificate. A null or empty array still builds a context that can connect; the manager may
     * present nothing until a leaf is installed.
     */
    public static SSLContext peerClientContext(String caPem, String expectedHostname,
                                               KeyManager[] keyManagers) throws Exception {
        X509Certificate ca = parseFirstCert(caPem);
        TrustManager[] tms = new TrustManager[]{new MeshCaTrust(ca, expectedHostname)};
        return HybridTls.newContext(keyManagers, tms);
    }

    /**
     * Subject CN, or null when the certificate has none.
     */
    public static String commonName(X509Certificate leaf) {
        if (leaf == null) {
            return null;
        }
        try {
            String rfc2253 = leaf.getSubjectX500Principal().getName(X500Principal.RFC2253);
            List<Rdn> rdns = new LdapName(rfc2253).getRdns();
            for (int i = rdns.size() - 1; i >= 0; i--) {
                Rdn rdn = rdns.get(i);
                if ("CN".equalsIgnoreCase(rdn.getType()) && rdn.getValue() != null) {
                    String cn = String.valueOf(rdn.getValue()).trim();
                    return cn.isEmpty() ? null : cn;
                }
            }
        } catch (InvalidNameException ignored) {
            return null;
        }
        return null;
    }

    /**
     * {@code base64url(SHA-256(cert.getEncoded()))} without padding.
     */
    public static String sha256Thumbprint(X509Certificate cert) {
        if (cert == null) {
            return null;
        }
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(cert.getEncoded());
            return Base64.getUrlEncoder().withoutPadding().encodeToString(digest);
        } catch (Exception ex) {
            return null;
        }
    }

    public static X509Certificate parseFirstCert(String pem) throws Exception {
        List<X509Certificate> all = parseCerts(pem);
        if (all.isEmpty()) {
            throw new IllegalArgumentException("mesh-tls: PEM contains no X.509 certificate");
        }
        return all.getFirst();
    }

    public static List<X509Certificate> parseCerts(String pem) throws Exception {
        if (pem == null || pem.isBlank()) {
            throw new IllegalArgumentException("mesh-tls: empty PEM");
        }
        CertificateFactory cf = CertificateFactory.getInstance("X.509");
        Collection<? extends Certificate> loaded =
                cf.generateCertificates(new ByteArrayInputStream(pem.getBytes(StandardCharsets.US_ASCII)));
        List<X509Certificate> out = new ArrayList<>();
        for (Certificate c : loaded) {
            if (c instanceof X509Certificate x) {
                out.add(x);
            }
        }
        return out;
    }

    private static final String OID_SERVER_AUTH = "1.3.6.1.5.5.7.3.1";
    private static final String OID_CLIENT_AUTH = "1.3.6.1.5.5.7.3.2";

    /**
     * Client-auth trust manager for the peer listener: accepts only peer leaf certificates signed
     * by {@code caPem} with {@code digitalSignature} key usage, {@code clientAuth} EKU, and an
     * {@code env-} CN. Advertises {@code caPem} in TLS {@code CertificateRequest}.
     */
    public static TrustManager[] meshClientTrust(String caPem) throws Exception {
        X509Certificate ca = parseFirstCert(caPem);
        return new TrustManager[]{new MeshClientCaTrust(ca)};
    }

    /**
     * Leaf matches {@code expected} as CN or a DNS SAN.
     */
    static boolean hostnameMatches(X509Certificate leaf, String expected) {
        if (leaf == null || expected == null || expected.isBlank()) {
            return false;
        }
        String want = expected.trim().toLowerCase(Locale.ROOT);
        String cn = commonName(leaf);
        if (cn != null && want.equals(cn.toLowerCase(Locale.ROOT))) {
            return true;
        }
        try {
            Collection<List<?>> sans = leaf.getSubjectAlternativeNames();
            if (sans != null) {
                for (List<?> san : sans) {
                    if (san != null && san.size() >= 2 && Integer.valueOf(2).equals(san.get(0))) {
                        String dns = String.valueOf(san.get(1)).trim().toLowerCase(Locale.ROOT);
                        if (want.equals(dns)) {
                            return true;
                        }
                    }
                }
            }
        } catch (Exception ignored) {
            // Ignore unreadable SANs.
        }
        return false;
    }

    private static final class MeshCaTrust extends X509ExtendedTrustManager {
        private final X509Certificate ca;
        private final String expectedHostname;

        MeshCaTrust(X509Certificate ca, String expectedHostname) {
            this.ca = ca;
            this.expectedHostname = expectedHostname;
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType)
                throws CertificateException {
            check(chain, false);
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType)
                throws CertificateException {
            check(chain, true);
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType, Socket socket)
                throws CertificateException {
            check(chain, false);
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType, Socket socket)
                throws CertificateException {
            check(chain, true);
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
                throws CertificateException {
            check(chain, false);
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
                throws CertificateException {
            check(chain, true);
        }

        @Override
        public X509Certificate[] getAcceptedIssuers() {
            return new X509Certificate[]{ca};
        }

        private void check(X509Certificate[] chain, boolean serverAuthRequired)
                throws CertificateException {
            if (chain == null || chain.length == 0) {
                throw new CertificateException("mesh-tls: empty peer chain");
            }
            if (ca == null) {
                throw new CertificateException("mesh-tls: missing mesh CA");
            }
            ca.checkValidity();
            if (ca.getBasicConstraints() < 0) {
                throw new CertificateException("mesh-tls: mesh CA lacks cA=true BasicConstraints");
            }
            boolean[] caKeyUsage = ca.getKeyUsage();
            if (caKeyUsage == null || caKeyUsage.length <= 5 || !caKeyUsage[5]) {
                throw new CertificateException("mesh-tls: mesh CA lacks keyCertSign KeyUsage");
            }
            X509Certificate leaf = chain[0];
            try {
                leaf.checkValidity();
                leaf.verify(ca.getPublicKey());
            } catch (CertificateException ce) {
                throw ce;
            } catch (Exception ex) {
                throw new CertificateException("mesh-tls: peer not signed by mesh CA", ex);
            }
            if (leaf.getBasicConstraints() != -1) {
                throw new CertificateException("mesh-tls: peer leaf must not be a CA certificate");
            }
            boolean[] leafKeyUsage = leaf.getKeyUsage();
            if (leafKeyUsage == null || leafKeyUsage.length == 0 || !leafKeyUsage[0]) {
                throw new CertificateException("mesh-tls: peer leaf lacks digitalSignature KeyUsage");
            }
            if (serverAuthRequired) {
                List<String> eku = leaf.getExtendedKeyUsage();
                if (eku == null || !eku.contains(OID_SERVER_AUTH)) {
                    throw new CertificateException("mesh-tls: peer server leaf lacks serverAuth EKU");
                }
            }
            if (expectedHostname == null || expectedHostname.isBlank()) {
                throw new CertificateException("mesh-tls: expectedHostname is required");
            }
            if (!hostnameMatches(leaf, expectedHostname)) {
                throw new CertificateException(
                        "mesh-tls: peer CN/SAN does not match " + expectedHostname);
            }
        }
    }

    private static final class MeshClientCaTrust extends X509ExtendedTrustManager {
        private final X509Certificate ca;

        MeshClientCaTrust(X509Certificate ca) {
            this.ca = ca;
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType)
                throws CertificateException {
            checkClient(chain);
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType, Socket socket)
                throws CertificateException {
            checkClient(chain);
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
                throws CertificateException {
            checkClient(chain);
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType)
                throws CertificateException {
            throw new CertificateException("mesh-tls: client trust manager does not validate servers");
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType, Socket socket)
                throws CertificateException {
            throw new CertificateException("mesh-tls: client trust manager does not validate servers");
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
                throws CertificateException {
            throw new CertificateException("mesh-tls: client trust manager does not validate servers");
        }

        @Override
        public X509Certificate[] getAcceptedIssuers() {
            return ca == null ? new X509Certificate[0] : new X509Certificate[]{ca};
        }

        private void checkClient(X509Certificate[] chain) throws CertificateException {
            if (chain == null || chain.length == 0) {
                throw new CertificateException("mesh-tls: empty peer client chain");
            }
            if (ca == null) {
                throw new CertificateException("mesh-tls: missing mesh CA");
            }
            ca.checkValidity();
            if (ca.getBasicConstraints() < 0) {
                throw new CertificateException("mesh-tls: mesh CA lacks cA=true BasicConstraints");
            }
            boolean[] caKeyUsage = ca.getKeyUsage();
            if (caKeyUsage == null || caKeyUsage.length <= 5 || !caKeyUsage[5]) {
                throw new CertificateException("mesh-tls: mesh CA lacks keyCertSign KeyUsage");
            }
            X509Certificate leaf = chain[0];
            try {
                leaf.checkValidity();
                leaf.verify(ca.getPublicKey());
            } catch (CertificateException ce) {
                throw ce;
            } catch (Exception ex) {
                throw new CertificateException("mesh-tls: peer client not signed by mesh CA", ex);
            }
            if (leaf.getBasicConstraints() != -1) {
                throw new CertificateException("mesh-tls: peer client leaf must not be a CA certificate");
            }
            boolean[] leafKeyUsage = leaf.getKeyUsage();
            if (leafKeyUsage == null || leafKeyUsage.length == 0 || !leafKeyUsage[0]) {
                throw new CertificateException("mesh-tls: peer client leaf lacks digitalSignature KeyUsage");
            }
            List<String> eku = leaf.getExtendedKeyUsage();
            if (eku == null || !eku.contains(OID_CLIENT_AUTH)) {
                throw new CertificateException("mesh-tls: peer client leaf lacks clientAuth EKU");
            }
            String cn = commonName(leaf);
            if (cn == null || !cn.toLowerCase(Locale.ROOT).startsWith("env-")) {
                throw new CertificateException("mesh-tls: peer client leaf CN must start with env-");
            }
        }
    }
}
