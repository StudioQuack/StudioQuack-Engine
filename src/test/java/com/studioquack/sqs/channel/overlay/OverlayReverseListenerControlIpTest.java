package com.studioquack.sqs.channel.overlay;

import com.studioquack.sqs.channel.TamperEventReporter;
import com.studioquack.sqs.channel.command.DaemonCommandHandler;
import com.studioquack.sqs.channel.command.DaemonCommandOutcome;
import com.studioquack.sqs.channel.command.DaemonCommandRegistry;
import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.junit.jupiter.api.Test;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509ExtendedTrustManager;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.util.Date;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OverlayReverseListenerControlIpTest {

    @Test
    void unconfiguredLoopbackStillRunsTheCommand() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        OverlayReverseListener listener = listener(calls);
        listener.start();
        try {
            assertFalse(listener.rejectsControlPlaneSource(InetAddress.getByName("127.0.0.1")));
            assertEquals(200, post(listener.boundPort()).statusCode());
            assertEquals(1, calls.get());
        } finally {
            listener.stop();
        }
    }

    @Test
    void listedAddressIsAcceptedAndAnyOtherAddressIsRefusedBeforeTheHandler() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        TamperEventReporter tamper = new TamperEventReporter();
        OverlayReverseListener listener = listener(calls);
        listener.setTamperEventReporter(tamper);
        listener.updateAllowedControlPlaneIps(List.of("100.64.0.10"));
        assertFalse(listener.rejectsControlPlaneSource(InetAddress.getByName("100.64.0.10")));
        assertTrue(listener.rejectsControlPlaneSource(InetAddress.getByName("100.64.0.99")));
        listener.start();
        try {
            HttpResponse<String> denied = post(listener.boundPort());
            assertEquals(403, denied.statusCode());
            assertTrue(denied.body().contains("Error_ControlPlaneIpDenied"));
            assertEquals(0, calls.get());
            assertEquals(1, tamper.queued());
            assertEquals("overlay.control_ip.rejected", tamper.drain().get(0).type());

            listener.updateAllowedControlPlaneIps(List.of("127.0.0.1"));
            assertEquals(200, post(listener.boundPort()).statusCode());
            assertEquals(1, calls.get());

            listener.updateAllowedControlPlaneIps(List.of("100.64.0.10"));
            assertEquals(403, post(listener.boundPort()).statusCode());
            assertEquals(1, calls.get());
        } finally {
            listener.stop();
        }
    }

    @Test
    void enforcedListenerBeforeDeliveryFailsClosed() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        OverlayReverseListener listener = listener(calls);
        listener.setControlPlaneIpEnforce(true);
        assertTrue(listener.rejectsControlPlaneSource(InetAddress.getByName("127.0.0.1")));
        listener.start();
        try {
            assertEquals(403, post(listener.boundPort()).statusCode());
            assertEquals(0, calls.get());
        } finally {
            listener.stop();
        }
    }

    @Test
    void emptyDeliveredAllowlistFailsClosed() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        OverlayReverseListener listener = listener(calls);
        listener.setControlPlaneIpEnforce(true);
        listener.updateAllowedControlPlaneIps(List.of());
        listener.start();
        try {
            assertEquals(403, post(listener.boundPort()).statusCode());
            assertEquals(0, calls.get());
        } finally {
            listener.stop();
        }
    }

    private static OverlayReverseListener listener(AtomicInteger calls) throws Exception {
        DaemonCommandHandler handler = new DaemonCommandHandler() {
            @Override
            public String type() {
                return "status";
            }

            @Override
            public DaemonCommandOutcome handle(com.studioquack.sqs.channel.command.DaemonCommand command) {
                calls.incrementAndGet();
                return DaemonCommandOutcome.ok("{\"ok\":true}");
            }
        };
        return new OverlayReverseListener("127.0.0.1", 0, serverContext(), false,
                null, null, new DaemonCommandRegistry(List.of(handler)), new com.fasterxml.jackson.databind.ObjectMapper());
    }

    private static HttpResponse<String> post(int port) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("https://127.0.0.1:" + port + "/sqvm/v1/command"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"commandId\":\"c-1\",\"type\":\"status\",\"payload\":null}"))
                .build();
        return client().send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static SSLContext serverContext() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        KeyPair pair = generator.generateKeyPair();
        long now = System.currentTimeMillis();
        X500Name name = new X500Name("CN=localhost");
        X509Certificate cert = new JcaX509CertificateConverter().getCertificate(
                new JcaX509v3CertificateBuilder(name, BigInteger.valueOf(now),
                        new Date(now - 60_000L), new Date(now + 3_600_000L), name, pair.getPublic())
                        .build(new JcaContentSignerBuilder("SHA256withRSA").build(pair.getPrivate())));
        KeyStore store = KeyStore.getInstance("PKCS12");
        store.load(null, null);
        store.setKeyEntry("leaf", pair.getPrivate(), new char[0], new X509Certificate[]{cert});
        KeyManagerFactory keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keys.init(store, new char[0]);
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(keys.getKeyManagers(), null, null);
        return context;
    }

    private static HttpClient client() throws Exception {
        TrustManager[] trustAll = {new X509ExtendedTrustManager() {
            @Override public void checkClientTrusted(X509Certificate[] c, String a) { }
            @Override public void checkClientTrusted(X509Certificate[] c, String a, Socket s) { }
            @Override public void checkClientTrusted(X509Certificate[] c, String a, SSLEngine e) { }
            @Override public void checkServerTrusted(X509Certificate[] c, String a) { }
            @Override public void checkServerTrusted(X509Certificate[] c, String a, Socket s) { }
            @Override public void checkServerTrusted(X509Certificate[] c, String a, SSLEngine e) { }
            @Override public X509Certificate[] getAcceptedIssuers() { return new X509Certificate[0]; }
        }};
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(null, trustAll, new SecureRandom());
        return HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).sslContext(context).build();
    }
}
