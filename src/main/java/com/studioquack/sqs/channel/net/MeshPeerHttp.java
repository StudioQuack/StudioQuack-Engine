package com.studioquack.sqs.channel.net;

import com.studioquack.common.security.tls.RotatingKeyManager;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Outbound HTTPS to a sibling {@code:8443}: trust store is ONLY the platform mesh CA; hostname verification is
 * CN/SAN {@code env-<targetEnvId>}; hybrid group enabled.
 */
@Slf4j
@Component
public final class MeshPeerHttp {

    private volatile String meshCaPem;
    private final ConcurrentHashMap<String, HttpClient> byEnv = new ConcurrentHashMap<>();
    private final NetTelemetry telemetry;
    private final ObjectProvider<ListenerKeyStore> listenerKeyProvider;
    private volatile ListenerKeyStore directKeys;

    public MeshPeerHttp() {
        this(null, null);
    }

    public MeshPeerHttp(NetTelemetry telemetry) {
        this(telemetry, null);
    }

    @Autowired
    public MeshPeerHttp(NetTelemetry telemetry, ObjectProvider<ListenerKeyStore> listenerKeys) {
        this.telemetry = telemetry;
        this.listenerKeyProvider = listenerKeys;
    }

    /**
     * Installs the listener identity used as the outbound client certificate. Safe before the
     * leaf exists: the key manager re-reads it on each handshake.
     */
    public void installListenerKeys(ListenerKeyStore keys) {
        this.directKeys = keys;
        var previous = new java.util.ArrayList<>(byEnv.values());
        byEnv.clear();
        for (HttpClient old : previous) {
            shutdownQuietly(old);
        }
    }

    public void installMeshCa(String pem) {
        if (pem == null || pem.isBlank()) {
            return;
        }
        if (pem.equals(meshCaPem)) {
            return;
        }
        this.meshCaPem = pem;
        var previous = new java.util.ArrayList<>(byEnv.values());
        byEnv.clear();
        for (HttpClient old : previous) {
            shutdownQuietly(old);
        }
    }

    public String meshCaPem() {
        return meshCaPem;
    }

    /**
     * Drops the cached (pooling) client for a peer after a dial-phase TLS/transport failure so the next
     * {@link #clientFor} rebuilds with a fresh pool — a silently-dead pooled socket or a half-open overlay flow
     * would otherwise keep failing on the same cached connections.
     */
    public void invalidate(String targetEnvId) {
        HttpClient removed = byEnv.remove(targetEnvId == null ? "" : targetEnvId.trim());
        shutdownQuietly(removed);
    }

    /** Drops all cached peer clients so rotated mTLS leaf certificates take effect on the next call. */
    public void invalidateAll() {
        var previous = new java.util.ArrayList<>(byEnv.values());
        byEnv.clear();
        for (HttpClient old : previous) {
            shutdownQuietly(old);
        }
    }

    private static void shutdownQuietly(HttpClient client) {
        if (client != null) {
            try {
                client.shutdown();
            } catch (RuntimeException ignored) {
                // Best-effort release of replaced HttpClient selector/connection pool.
            }
        }
    }

    public HttpClient clientFor(String targetEnvId) {
        String ca = meshCaPem;
        if (ca == null || ca.isBlank()) {
            throw new IllegalStateException("mesh peer HTTPS: mesh CA not installed (handshake first)");
        }
        String envId = targetEnvId == null ? "" : targetEnvId.trim();
        return byEnv.computeIfAbsent(envId, id -> build(ca, PeerAddressResolver.hostnameFor(id)));
    }

    private ListenerKeyStore listenerKeys() {
        ListenerKeyStore direct = this.directKeys;
        if (direct != null) {
            return direct;
        }
        return listenerKeyProvider == null ? null : listenerKeyProvider.getIfAvailable();
    }

    private HttpClient build(String caPem, String expectedHostname) {
        try {
            ListenerKeyStore keys = listenerKeys();
            KeyManager[] managers = keys == null ? null : new KeyManager[]{
                    new RotatingKeyManager(keys::leaf, keys::privateKey)};
            SSLContext ctx = MeshTls.peerClientContext(caPem, expectedHostname, managers);
            SSLParameters params = com.studioquack.common.security.tls.HybridTls.hybridParameters(ctx, true);
            params.setEndpointIdentificationAlgorithm(null);
            return HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(5))
                    .sslContext(ctx)
                    .sslParameters(params)
                    .build();
        } catch (Exception ex) {
            if (telemetry != null) {
                telemetry.noteTlsHandshakeError();
            }
            throw new IllegalStateException("mesh peer HTTPS: failed to build client for "
                    + expectedHostname, ex);
        }
    }
}
