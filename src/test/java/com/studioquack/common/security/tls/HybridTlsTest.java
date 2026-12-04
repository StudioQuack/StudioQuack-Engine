package com.studioquack.common.security.tls;

import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.operator.ContentSigner;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.junit.jupiter.api.Test;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSession;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;
import java.lang.reflect.Proxy;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.Security;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Date;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Proves BCJSSE actually negotiates {@code X25519MLKEM768} (SunJSSE accepts
 * the name and ignores it). Hybrid-only vs hybrid-only must succeed; classic
 * fallback must succeed; classic vs hybrid-only must fail.
 */
class HybridTlsTest {

    @Test
    void available_isTrue() {
        assertTrue(HybridTls.available(), "BCJSSE must expose X25519MLKEM768");
    }

    @Test
    void doesNotRegisterBcJsseGlobally() {
        HybridTls.newContext(null, null);
        assertTrue(Security.getProvider("BCJSSE") == null,
                "BCJSSE must stay scoped to our contexts — not Security.insertProviderAt");
    }

    @Test
    void hybridOnly_handshakeSucceeds() throws Exception {
        HandshakeResult r = handshake(
                new String[]{HybridTls.HYBRID_GROUP},
                new String[]{HybridTls.HYBRID_GROUP});
        assertTrue(r.ok, "hybrid-only peers must complete a TLS 1.3 handshake: " + r.error);
        // negotiatedGroup is best-effort; the hybrid-only success is the proof.
        assertNotNull(r.group);
    }

    @Test
    void classicClient_againstHybridPlusClassic_succeeds() throws Exception {
        HandshakeResult r = handshake(
                HybridTls.NAMED_GROUPS,
                new String[]{"x25519"});
        assertTrue(r.ok, "classic-only client must fall back against a hybrid+classic server: " + r.error);
    }

    @Test
    void classicClient_againstHybridOnly_fails() throws Exception {
        HandshakeResult r = handshake(
                new String[]{HybridTls.HYBRID_GROUP},
                new String[]{"x25519"});
        assertFalse(r.ok, "x25519-only client vs hybrid-only server must fail — otherwise the group is ignored");
    }

    @Test
    void strictPq_enforcesTls13Hybrid256AndRefusesClassicOrTls12() throws Exception {
        SSLContext ctx = HybridTls.newContext(null, null);
        SSLParameters strict = HybridTls.strictPqParameters(ctx);
        assertArrayEquals(HybridTls.STRICT_TLS13, strict.getProtocols());
        assertArrayEquals(new String[]{HybridTls.HYBRID_GROUP}, strict.getNamedGroups());
        assertTrue(Arrays.asList(strict.getCipherSuites()).contains("TLS_AES_256_GCM_SHA384"));
        for (String suite : strict.getCipherSuites()) {
            assertFalse(suite.contains("128"), suite);
            assertFalse(suite.startsWith("TLS_ECDHE"), suite);
        }
        SSLParameters relaxed = HybridTls.hybridParameters(ctx, true);
        assertEquals("TLSv1.3", relaxed.getProtocols()[0]);
        assertTrue(Arrays.asList(relaxed.getProtocols()).contains("TLSv1.2"));

        HandshakeResult classic = strictHandshake(new String[]{"x25519"}, new String[]{"TLSv1.3"});
        assertFalse(classic.ok, classic.error);
        HandshakeResult tls12 = strictHandshake(new String[]{HybridTls.HYBRID_GROUP}, new String[]{"TLSv1.2"});
        assertFalse(tls12.ok, tls12.error);
        HandshakeResult hybrid = strictHandshake(new String[]{HybridTls.HYBRID_GROUP}, HybridTls.STRICT_TLS13);
        assertTrue(hybrid.ok, hybrid.error);
    }

    @Test
    void downgradeCallbackFiresForKnownClassicGroupOnly() {
        SSLSession classic = groupSession("x25519");
        assertFalse(HybridTls.isPqNegotiated(classic));
        AtomicReference<String> seen = new AtomicReference<>();
        HybridTls.PQ_DOWNGRADE.set(seen::set);
        try {
            HybridTls.logNegotiatedOnce(classic, "env-downgrade-" + UUID.randomUUID());
            assertEquals("x25519", seen.get());
            seen.set(null);
            HybridTls.logNegotiatedOnce(groupSession("X25519MLKEM768"), "env-pq-" + UUID.randomUUID());
            assertEquals(null, seen.get());
        } finally {
            HybridTls.PQ_DOWNGRADE.set(null);
        }
        assertTrue(HybridTls.isPqNegotiated(groupSession("x25519MlKeM768")));
    }

    private static SSLSession groupSession(String group) {
        return (SSLSession) Proxy.newProxyInstance(
                SSLSession.class.getClassLoader(),
                new Class<?>[]{SSLSession.class},
                (proxy, method, args) -> {
                    if ("getValueNames".equals(method.getName())) {
                        return new String[]{"negotiatedGroup"};
                    }
                    if ("getValue".equals(method.getName())) {
                        return group;
                    }
                    if (method.getReturnType() == boolean.class) {
                        return false;
                    }
                    if (method.getReturnType() == int.class) {
                        return 0;
                    }
                    if (method.getReturnType() == long.class) {
                        return 0L;
                    }
                    return null;
                });
    }

    private static HandshakeResult handshake(String[] serverGroups, String[] clientGroups) throws Exception {
        EphemeralPki pki = EphemeralPki.generate();
        SSLContext serverCtx = HybridTls.newContext(pki.keyManagers, null);
        SSLContext clientCtx = HybridTls.newContext(null, pki.trustManagers);

        try (SSLServerSocket server = (SSLServerSocket) serverCtx.getServerSocketFactory()
                .createServerSocket()) {
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            SSLParameters sp = HybridTls.parameters(serverCtx, false, serverGroups);
            server.setSSLParameters(sp);
            int port = server.getLocalPort();
            AtomicReference<Exception> serverErr = new AtomicReference<>();
            Thread acceptor = new Thread(() -> {
                try (SSLSocket accepted = (SSLSocket) server.accept()) {
                    accepted.setSoTimeout(8_000);
                    accepted.startHandshake();
                } catch (Exception ex) {
                    serverErr.set(ex);
                }
            }, "hybrid-tls-server");
            acceptor.setDaemon(true);
            acceptor.start();

            Exception clientErr = null;
            String group = "unknown";
            try (SSLSocket client = (SSLSocket) clientCtx.getSocketFactory().createSocket()) {
                SSLParameters cp = HybridTls.parameters(clientCtx, true, clientGroups);
                client.setSSLParameters(cp);
                client.setSoTimeout(8_000);
                client.connect(new InetSocketAddress("127.0.0.1", port), 8_000);
                client.startHandshake();
                group = HybridTls.negotiatedGroup(client.getSession());
            } catch (java.io.IOException ex) {
                clientErr = ex;
            }
            acceptor.join(8_000);
            if (clientErr == null) {
                return new HandshakeResult(true, group, null);
            }
            return new HandshakeResult(false, group, clientErr.getClass().getSimpleName()
                    + ": " + clientErr.getMessage());
        }
    }

    private static HandshakeResult strictHandshake(String[] clientGroups, String[] clientProtocols) throws Exception {
        EphemeralPki pki = EphemeralPki.generate();
        SSLContext serverCtx = HybridTls.newContext(pki.keyManagers, null);
        SSLContext clientCtx = HybridTls.newContext(null, pki.trustManagers);
        try (SSLServerSocket server = (SSLServerSocket) serverCtx.getServerSocketFactory().createServerSocket()) {
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            server.setSSLParameters(HybridTls.strictPqParameters(serverCtx));
            int port = server.getLocalPort();
            AtomicReference<Exception> serverErr = new AtomicReference<>();
            Thread acceptor = new Thread(() -> {
                try (SSLSocket accepted = (SSLSocket) server.accept()) {
                    accepted.setSoTimeout(8_000);
                    accepted.startHandshake();
                } catch (Exception ex) {
                    serverErr.set(ex);
                }
            }, "hybrid-tls-strict");
            acceptor.setDaemon(true);
            acceptor.start();
            Exception clientErr = null;
            try (SSLSocket client = (SSLSocket) clientCtx.getSocketFactory().createSocket()) {
                SSLParameters cp = HybridTls.parameters(clientCtx, true, clientGroups);
                cp.setProtocols(clientProtocols);
                client.setSSLParameters(cp);
                client.setSoTimeout(8_000);
                client.connect(new InetSocketAddress("127.0.0.1", port), 8_000);
                client.startHandshake();
            } catch (java.io.IOException ex) {
                clientErr = ex;
            }
            acceptor.join(8_000);
            if (clientErr == null && serverErr.get() == null) {
                return new HandshakeResult(true, "strict", null);
            }
            Exception err = clientErr != null ? clientErr : serverErr.get();
            return new HandshakeResult(false, "strict", err.getClass().getSimpleName() + ": " + err.getMessage());
        }
    }

    private record HandshakeResult(boolean ok, String group, String error) {
    }

    /**
     * Self-signed RSA leaf used only for this handshake. Signing uses a local
     * BC provider instance — not {@code Security.addProvider}.
     */
    private static final class EphemeralPki {
        final javax.net.ssl.KeyManager[] keyManagers;
        final javax.net.ssl.TrustManager[] trustManagers;

        private EphemeralPki(javax.net.ssl.KeyManager[] keyManagers,
                             javax.net.ssl.TrustManager[] trustManagers) {
            this.keyManagers = keyManagers;
            this.trustManagers = trustManagers;
        }

        static EphemeralPki generate() throws Exception {
            BouncyCastleProvider bc = new BouncyCastleProvider();
            KeyPairGenerator kpg = KeyPairGenerator.getInstance("RSA");
            kpg.initialize(2048);
            KeyPair kp = kpg.generateKeyPair();
            Instant notBefore = Instant.now().minus(1, ChronoUnit.MINUTES);
            Instant notAfter = notBefore.plus(2, ChronoUnit.DAYS);
            JcaX509v3CertificateBuilder builder = new JcaX509v3CertificateBuilder(
                    new X500Name("CN=hybrid-tls-test"),
                    BigInteger.valueOf(System.nanoTime()),
                    Date.from(notBefore),
                    Date.from(notAfter),
                    new X500Name("CN=hybrid-tls-test"),
                    kp.getPublic());
            ContentSigner signer = new JcaContentSignerBuilder("SHA256withRSA")
                    .setProvider(bc)
                    .build(kp.getPrivate());
            X509Certificate cert = new JcaX509CertificateConverter()
                    .setProvider(bc)
                    .getCertificate(builder.build(signer));

            KeyStore ks = KeyStore.getInstance("PKCS12");
            ks.load(null, null);
            char[] pw = "test".toCharArray();
            ks.setKeyEntry("leaf", kp.getPrivate(), pw, new X509Certificate[]{cert});
            KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(ks, pw);

            KeyStore ts = KeyStore.getInstance("PKCS12");
            ts.load(null, null);
            ts.setCertificateEntry("leaf", cert);
            TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(ts);
            return new EphemeralPki(kmf.getKeyManagers(), tmf.getTrustManagers());
        }
    }
}
