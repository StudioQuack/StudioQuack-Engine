package com.studioquack.sqs.aimodel;

import com.studioquack.sqs.config.HostAllowlists;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import com.sun.net.httpserver.HttpServer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProviderDialGuardTest {

    @Test
    void loopbackIsAllowed() {
        assertNull(ProviderDialGuard.refusal("http://127.0.0.1:1234/v1/models"));
        assertNull(ProviderDialGuard.refusal("http://localhost:1234/v1/models"));
        assertNull(ProviderDialGuard.refusal("http://[::1]:1234/v1/models"));
    }

    @Test
    void configuredHostListRefusesOtherProviders() {
        HostAllowlists.setForTests("127.0.0.1", "");
        try {
            assertNull(ProviderDialGuard.refusal("http://127.0.0.1:1234/v1/models"));
            assertNotNull(ProviderDialGuard.refusal("https://example.com/v1/models"));
        } finally {
            HostAllowlists.clearForTests();
        }
    }

    @Test
    void privateAndMetadataAreRefused() {
        assertNotNull(ProviderDialGuard.refusal("http://169.254.169.254/latest/meta-data"));
        assertNotNull(ProviderDialGuard.refusal("http://10.0.0.1/v1/models"));
        assertNotNull(ProviderDialGuard.refusal("http://192.168.1.10/v1/models"));
        assertNotNull(ProviderDialGuard.refusal("http://172.16.0.2/v1/models"));
        assertNotNull(ProviderDialGuard.refusal("http://100.64.0.1/v1/models"));
        assertTrue(ProviderDialGuard.refusal("file:///etc/passwd").toLowerCase().contains("http"));
    }

    @Test
    void dnsRebindingToPrivateIpMidFlightIsBlockedByTunnel() throws Exception {
        HttpServer target = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        AtomicInteger targetHits = new AtomicInteger();
        target.createContext("/v1/models", ex -> {
            targetHits.incrementAndGet();
            byte[] out = "{\"data\":[]}".getBytes();
            ex.sendResponseHeaders(200, out.length);
            ex.getResponseBody().write(out);
            ex.close();
        });
        target.start();
        ProviderDialGuard.DnsLookup prev = ProviderDialGuard.dnsLookup;
        try {
            AtomicInteger lookups = new AtomicInteger();
            ProviderDialGuard.dnsLookup = host -> {
                if ("rebind.example".equals(host)) {
                    // First lookup (pre-flight check) returns a public IP; second lookup (connect) rebinds to metadata IP!
                    return lookups.incrementAndGet() == 1
                            ? new InetAddress[]{InetAddress.getByName("93.184.216.34")}
                            : new InetAddress[]{InetAddress.getByName("169.254.169.254")};
                }
                if ("local-alias.example".equals(host)) {
                    return new InetAddress[]{InetAddress.getByName("127.0.0.1")};
                }
                return prev.lookup(host);
            };

            assertNull(ProviderDialGuard.refusal("http://rebind.example:" + target.getAddress().getPort() + "/v1/models"));
            HttpClient guarded = ProviderDialGuard.newHttpClient(Duration.ofSeconds(3));
            HttpResponse<String> blocked = guarded.send(
                    HttpRequest.newBuilder(URI.create("http://rebind.example:" + target.getAddress().getPort() + "/v1/models"))
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(403, blocked.statusCode(), "DNS rebinding to link-local metadata IP must be blocked on connect");
            assertEquals(0, targetHits.get());

            HttpResponse<String> alias = guarded.send(
                    HttpRequest.newBuilder(URI.create("http://local-alias.example:" + target.getAddress().getPort() + "/v1/models"))
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(403, alias.statusCode(),
                    "a public name that resolves to loopback is not a literal loopback target");
            assertEquals(0, targetHits.get());
        } finally {
            ProviderDialGuard.dnsLookup = prev;
            target.stop(0);
        }
    }
}
