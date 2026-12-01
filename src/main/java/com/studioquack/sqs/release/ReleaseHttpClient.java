package com.studioquack.sqs.release;

import com.studioquack.sqs.channel.config.SqsChannelProperties;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import java.io.Closeable;
import java.io.IOException;
import java.net.Authenticator;
import java.net.CookieHandler;
import java.net.ProxySelector;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

/**
 * HTTPS client for {@code /releases/client/**} artifacts on the control-plane origin (
 * {@code sqs.backend.base-url}). Follows up to {@value #MAX_REDIRECTS} HTTPS redirects manually
 * while never forwarding channel credentials off the configured HTTPS control-plane origin.
 */
@Component
public class ReleaseHttpClient {

    public static final String ENV_ID_HEADER = "X-SQ-Env-Id";
    public static final String PRO_RELEASE_PATH_PREFIX = "/releases/client/sqs-pro/";
    static final int MAX_REDIRECTS = 3;

    private final HttpClient client;
    private final SqsChannelProperties channelProps;
    private final URI configuredBackendOrigin;

    public ReleaseHttpClient(SqsChannelProperties channelProps) {
        this(channelProps, defaultClient(), "");
    }

    @Autowired
    public ReleaseHttpClient(SqsChannelProperties channelProps,
                             @Value("${sqs.backend.base-url:}") String backendBaseUrl) {
        this(channelProps, defaultClient(), backendBaseUrl);
    }

    /** Test hook: supply a client (e.g. plain HTTP to a loopback fake server). */
    private ReleaseHttpClient(SqsChannelProperties channelProps, HttpClient rawClient, String backendBaseUrl) {
        this.channelProps = channelProps;
        this.configuredBackendOrigin = parseOrigin(backendBaseUrl);
        this.client = new RedirectSafeHttpClient(rawClient);
    }

    /** Test hook without channel properties (no bearer). */
    public static ReleaseHttpClient forTests(HttpClient client) {
        return forTests(new SqsChannelProperties(), client, "");
    }

    /** Test hook with explicit channel properties. */
    public static ReleaseHttpClient forTests(SqsChannelProperties channelProps, HttpClient client) {
        return forTests(channelProps, client, "");
    }

    /** Test hook with explicit channel properties and configured control-plane base URL. */
    public static ReleaseHttpClient forTests(SqsChannelProperties channelProps, HttpClient client,
                                             String backendBaseUrl) {
        return new ReleaseHttpClient(channelProps, client, backendBaseUrl);
    }

    public HttpClient client() {
        return client;
    }

    public HttpRequest.Builder get(URI uri, Duration timeout) {
        HttpRequest.Builder builder = HttpRequest.newBuilder(uri).timeout(timeout).GET();
        if (shouldAttachProCredentials(uri)) {
            String bearer = channelProps.getBearer();
            if (bearer == null || bearer.isBlank()) {
                throw new IllegalStateException("sqs-pro release fetch requires a channel bearer");
            }
            builder.header("Authorization", "Bearer " + bearer);
            String envId = channelProps.getEnvId();
            if (envId != null && !envId.isBlank()) {
                builder.header(ENV_ID_HEADER, envId.trim());
            }
        }
        return builder;
    }

    private boolean shouldAttachProCredentials(URI uri) {
        if (!requiresProBearer(uri)) {
            return false;
        }
        if (uri.getScheme() == null || !"https".equalsIgnoreCase(uri.getScheme())) {
            return false;
        }
        if (configuredBackendOrigin != null && !sameOrigin(uri, configuredBackendOrigin)) {
            return false;
        }
        return true;
    }

    static boolean requiresProBearer(URI uri) {
        if (uri == null) {
            return false;
        }
        String rawPath = uri.getRawPath();
        if (rawPath == null || rawPath.isBlank() || rawPath.indexOf('\\') >= 0 || rawPath.contains("..")) {
            return false;
        }
        String normalized = uri.normalize().getPath();
        return normalized != null && normalized.startsWith(PRO_RELEASE_PATH_PREFIX);
    }

    private static URI parseOrigin(String rawUrl) {
        if (rawUrl == null || rawUrl.isBlank()) {
            return null;
        }
        try {
            URI u = URI.create(rawUrl.trim());
            return (u.getScheme() == null || u.getHost() == null) ? null : u;
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    static boolean sameOrigin(URI a, URI b) {
        if (a == null || b == null || a.getScheme() == null || b.getScheme() == null
                || a.getHost() == null || b.getHost() == null) {
            return false;
        }
        return a.getScheme().equalsIgnoreCase(b.getScheme())
                && a.getHost().equalsIgnoreCase(b.getHost())
                && effectivePort(a) == effectivePort(b);
    }

    private static int effectivePort(URI u) {
        if (u.getPort() > 0) {
            return u.getPort();
        }
        return "https".equalsIgnoreCase(u.getScheme()) ? 443 : 80;
    }

    private static HttpClient defaultClient() {
        return HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(15))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
    }

    private static boolean isRedirectStatus(int status) {
        return status == 301 || status == 302 || status == 303 || status == 307 || status == 308;
    }

    private static final class RedirectSafeHttpClient extends HttpClient {
        private final HttpClient delegate;

        private RedirectSafeHttpClient(HttpClient delegate) {
            this.delegate = delegate;
        }

        @Override
        public Optional<CookieHandler> cookieHandler() {
            return delegate.cookieHandler();
        }

        @Override
        public Optional<Duration> connectTimeout() {
            return delegate.connectTimeout();
        }

        @Override
        public Redirect followRedirects() {
            return Redirect.NEVER;
        }

        @Override
        public Optional<ProxySelector> proxy() {
            return delegate.proxy();
        }

        @Override
        public SSLContext sslContext() {
            return delegate.sslContext();
        }

        @Override
        public SSLParameters sslParameters() {
            return delegate.sslParameters();
        }

        @Override
        public Optional<Authenticator> authenticator() {
            return delegate.authenticator();
        }

        @Override
        public Version version() {
            return delegate.version();
        }

        @Override
        public Optional<Executor> executor() {
            return delegate.executor();
        }

        @Override
        public <T> HttpResponse<T> send(HttpRequest request, HttpResponse.BodyHandler<T> responseBodyHandler)
                throws IOException, InterruptedException {
            HttpRequest current = request;
            for (int hop = 0; hop <= MAX_REDIRECTS; hop++) {
                HttpResponse<T> resp = delegate.send(current, responseBodyHandler);
                if (!isRedirectStatus(resp.statusCode())) {
                    return resp;
                }
                closeBodyIfStream(resp.body());
                if (hop == MAX_REDIRECTS) {
                    throw new IOException("Release HTTP redirect limit (" + MAX_REDIRECTS + ") exceeded");
                }
                String location = resp.headers().firstValue("Location").orElse(null);
                if (location == null || location.isBlank()) {
                    throw new IOException("Release HTTP redirect missing Location header");
                }
                URI target;
                try {
                    target = current.uri().resolve(location.trim());
                } catch (IllegalArgumentException badLoc) {
                    throw new IOException("Invalid release redirect Location URI", badLoc);
                }
                if (target.getScheme() == null || !"https".equalsIgnoreCase(target.getScheme())
                        || target.getHost() == null || target.getHost().isBlank()
                        || target.getUserInfo() != null) {
                    throw new IOException("Refusing non-HTTPS or credential-bearing release redirect target");
                }
                HttpRequest.Builder next = HttpRequest.newBuilder(target).GET();
                current.timeout().ifPresent(next::timeout);
                for (Map.Entry<String, List<String>> hdr : current.headers().map().entrySet()) {
                    String lower = hdr.getKey().toLowerCase(Locale.ROOT);
                    if ("authorization".equals(lower) || ENV_ID_HEADER.toLowerCase(Locale.ROOT).equals(lower)
                            || "host".equals(lower)) {
                        continue;
                    }
                    for (String v : hdr.getValue()) {
                        next.header(hdr.getKey(), v);
                    }
                }
                current = next.build();
            }
            throw new IOException("Release HTTP redirect limit exceeded");
        }

        @Override
        public <T> CompletableFuture<HttpResponse<T>> sendAsync(
                HttpRequest request, HttpResponse.BodyHandler<T> responseBodyHandler) {
            return delegate.sendAsync(request, responseBodyHandler);
        }

        @Override
        public <T> CompletableFuture<HttpResponse<T>> sendAsync(
                HttpRequest request,
                HttpResponse.BodyHandler<T> responseBodyHandler,
                HttpResponse.PushPromiseHandler<T> pushPromiseHandler) {
            return delegate.sendAsync(request, responseBodyHandler, pushPromiseHandler);
        }

        private static void closeBodyIfStream(Object body) {
            if (body instanceof Closeable c) {
                try {
                    c.close();
                } catch (IOException ignored) {
                    // best-effort cleanup on redirect hop
                }
            }
        }
    }
}
