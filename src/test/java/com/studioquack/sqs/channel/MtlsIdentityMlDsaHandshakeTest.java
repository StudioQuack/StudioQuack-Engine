package com.studioquack.sqs.channel;

import com.studioquack.common.security.tls.HybridTls;
import com.studioquack.common.security.tls.RotatingKeyManager;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsExchange;
import com.sun.net.httpserver.HttpsServer;
import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x509.BasicConstraints;
import org.bouncycastle.asn1.x509.ExtendedKeyUsage;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.asn1.x509.KeyPurposeId;
import org.bouncycastle.asn1.x509.KeyUsage;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.jcajce.interfaces.MLDSAPrivateKey;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Base64;
import java.util.Date;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ML-DSA-65 mTLS through {@link MtlsIdentity}, {@link RotatingKeyManager}, and {@link HybridTls}.
 */
class MtlsIdentityMlDsaHandshakeTest {

    private HttpsServer server;

    @AfterEach
    void stop() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void mlDsaIdentityCompletesTls13MutualHandshakeAndRejectsUntrustedClient(@TempDir Path dir) throws Exception {
        BouncyCastleProvider bc = new BouncyCastleProvider();
        KeyPair caKp = KeyPairGenerator.getInstance("ML-DSA-65", bc).generateKeyPair();
        X509Certificate ca = selfSignedCa(bc, caKp);
        MtlsIdentity serverId = enrolled(dir.resolve("server"), bc, caKp, ca, "sqs-server", 2);
        MtlsIdentity clientId = enrolled(dir.resolve("client"), bc, caKp, ca, "sqs-client", 3);
        assertTrue(serverId.leafCert().getPublicKey().getAlgorithm().toUpperCase().contains("ML-DSA"));

        KeyPair rogueCaKp = KeyPairGenerator.getInstance("ML-DSA-65", bc).generateKeyPair();
        X509Certificate rogueCa = selfSignedCa(bc, rogueCaKp);
        MtlsIdentity rogueId = enrolled(dir.resolve("rogue"), bc, rogueCaKp, rogueCa, "sqs-rogue", 4);

        SSLContext serverCtx = HybridTls.newContext(
                new KeyManager[]{new RotatingKeyManager(serverId::leafCert, serverId::identityPrivateKey)},
                serverId.trustManagers());
        int port = start(serverCtx);

        SSLContext clientCtx = HybridTls.newContext(clientId.keyManagers(), clientId.trustManagers());
        assertEquals("TLSv1.3", get(clientCtx, port));

        SSLContext rogueCtx = HybridTls.newContext(rogueId.keyManagers(), serverId.trustManagers());
        assertThrows(Exception.class, () -> get(rogueCtx, port));
    }

    private int start(SSLContext serverCtx) throws Exception {
        server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(serverCtx) {
            @Override
            public void configure(com.sun.net.httpserver.HttpsParameters params) {
                SSLParameters sp = HybridTls.strictPqParameters(getSSLContext());
                sp.setNeedClientAuth(true);
                params.setSSLParameters(sp);
            }
        });
        server.createContext("/", ex -> {
            String protocol = ex instanceof HttpsExchange https && https.getSSLSession() != null
                    ? https.getSSLSession().getProtocol() : "";
            byte[] body = protocol.getBytes(StandardCharsets.US_ASCII);
            ex.sendResponseHeaders(200, body.length);
            try (var out = ex.getResponseBody()) {
                out.write(body);
            }
        });
        server.start();
        return server.getAddress().getPort();
    }

    private static String get(SSLContext clientCtx, int port) throws Exception {
        SSLParameters cp = HybridTls.strictPqParameters(clientCtx);
        cp.setEndpointIdentificationAlgorithm(null);
        HttpClient client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .sslContext(clientCtx)
                .sslParameters(cp)
                .build();
        HttpResponse<String> response = client.send(
                HttpRequest.newBuilder(URI.create("https://127.0.0.1:" + port + "/"))
                        .timeout(Duration.ofSeconds(10))
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode());
        return response.body();
    }

    private static MtlsIdentity enrolled(Path dir, BouncyCastleProvider bc, KeyPair caKp,
                                         X509Certificate ca, String cn, long serial) throws Exception {
        MtlsIdentity id = MtlsIdentity.loadOrCreate(dir);
        PrivateKey priv = id.identityPrivateKey();
        PublicKey pub = priv instanceof MLDSAPrivateKey mldsa ? mldsa.getPublicKey() : null;
        assertTrue(pub != null);
        Instant nb = Instant.now().minus(1, ChronoUnit.MINUTES);
        JcaX509v3CertificateBuilder leaf = new JcaX509v3CertificateBuilder(
                new X500Name("CN=sq-env-ca"), BigInteger.valueOf(serial), Date.from(nb),
                Date.from(nb.plus(2, ChronoUnit.DAYS)), new X500Name("CN=" + cn), pub);
        leaf.addExtension(Extension.basicConstraints, true, new BasicConstraints(false));
        leaf.addExtension(Extension.keyUsage, true, new KeyUsage(KeyUsage.digitalSignature));
        leaf.addExtension(Extension.extendedKeyUsage, false, new ExtendedKeyUsage(new KeyPurposeId[]{
                KeyPurposeId.id_kp_serverAuth, KeyPurposeId.id_kp_clientAuth}));
        leaf.addExtension(Extension.subjectAlternativeName, false, new GeneralNames(new GeneralName[]{
                new GeneralName(GeneralName.dNSName, "localhost"),
                new GeneralName(GeneralName.iPAddress, "127.0.0.1")}));
        X509Certificate cert = new JcaX509CertificateConverter().setProvider(bc).getCertificate(
                leaf.build(new JcaContentSignerBuilder("ML-DSA-65").setProvider(bc).build(caKp.getPrivate())));
        id.persistSignedBundle(pem(cert.getEncoded()), pem(ca.getEncoded()));
        return id;
    }

    private static X509Certificate selfSignedCa(BouncyCastleProvider bc, KeyPair caKp) throws Exception {
        Instant nb = Instant.now().minus(1, ChronoUnit.MINUTES);
        JcaX509v3CertificateBuilder ca = new JcaX509v3CertificateBuilder(
                new X500Name("CN=sq-env-ca"), BigInteger.ONE, Date.from(nb),
                Date.from(nb.plus(3, ChronoUnit.DAYS)), new X500Name("CN=sq-env-ca"), caKp.getPublic());
        ca.addExtension(Extension.basicConstraints, true, new BasicConstraints(true));
        ca.addExtension(Extension.keyUsage, true, new KeyUsage(KeyUsage.keyCertSign | KeyUsage.cRLSign));
        return new JcaX509CertificateConverter().setProvider(bc).getCertificate(
                ca.build(new JcaContentSignerBuilder("ML-DSA-65").setProvider(bc).build(caKp.getPrivate())));
    }

    private static String pem(byte[] der) {
        return "-----BEGIN CERTIFICATE-----\n"
                + Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII)).encodeToString(der)
                + "\n-----END CERTIFICATE-----\n";
    }
}
