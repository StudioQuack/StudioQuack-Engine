package com.studioquack.sqs.aimodel;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.net.Authenticator;
import java.net.PasswordAuthentication;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Flow;

/**
 * SSRF-class dial jail for operator-pushed provider URLs ({@code test-connection},
 * {@code set-ai-model}, {@code list-models}, LLM proxy). Loopback is allowed (LM Studio
 * {@code http://127.0.0.1:1234}). Hostname dials route through an in-process loopback tunnel that
 * resolves and validates DNS once and connects sockets directly by verified {@link InetAddress},
 * eliminating DNS-rebinding TOCTOU while preserving JDK TLS SNI, hostname verification, and HTTP/2.
 */
public final class ProviderDialGuard {

    /** Maximum buffered response size (32 MiB) for unary provider HTTP calls. */
    public static final int MAX_BUFFERED_RESPONSE_BYTES = 32 * 1024 * 1024;
    private static final int TUNNEL_CONNECT_TIMEOUT_MS = 5_000;
    private static final int TUNNEL_HANDSHAKE_TIMEOUT_MS = 10_000;
    private static final int MAX_HEADER_LINES = 128;
    /** Daemon operations port. Never a provider dial target. */
    private static final int DENIED_DAEMON_PORT = 9876;

    @FunctionalInterface
    interface DnsLookup {
        InetAddress[] lookup(String host) throws UnknownHostException;
    }

    /** Package-private test seam for simulating DNS rebinding. */
    static volatile DnsLookup dnsLookup = InetAddress::getAllByName;

    private static volatile VerifiedDialTunnel sharedTunnel;

    private ProviderDialGuard() {}

    /**
     * Builds an {@link HttpClient} whose hostname dials pass through the verified-IP tunnel so
     * {@code HttpClient} never performs an unverified second DNS lookup on connect.
     */
    public static HttpClient newHttpClient(Duration connectTimeout) {
        Duration timeout = connectTimeout == null ? Duration.ofSeconds(5) : connectTimeout;
        VerifiedDialTunnel tunnel = ensureTunnel();
        return HttpClient.newBuilder()
                .connectTimeout(timeout)
                .followRedirects(HttpClient.Redirect.NEVER)
                .proxy(new GuardedProxySelector(tunnel.port()))
                .authenticator(tunnel.proxyAuthenticator())
                .build();
    }

    /** {@code null} when {@code url} is absent or may be dialed. */
    public static String refusalIfPresent(String url) {
        if (url == null || url.isBlank()) {
            return null;
        }
        return refusal(url);
    }

    /** {@code null} when the URL may be dialed; otherwise an operator-facing reason. */
    public static String refusal(String url) {
        if (url == null || url.isBlank()) {
            return "Provider URL is empty";
        }
        URI uri;
        try {
            uri = URI.create(url.trim());
        } catch (IllegalArgumentException e) {
            return "Provider URL is not a valid URI";
        }
        try {
            resolveVerifiedAddress(uri);
            return null;
        } catch (DialRefusedException e) {
            return e.getMessage();
        }
    }

    /**
     * Validates scheme/userinfo/host and resolves a verified {@link InetAddress} for {@code uri}.
     * Every address returned by DNS must pass the SSRF filter.
     */
    public static InetAddress resolveVerifiedAddress(URI uri) throws DialRefusedException {
        if (uri == null) {
            throw new DialRefusedException("Provider URL is empty");
        }
        String scheme = uri.getScheme();
        if (scheme == null
                || !(scheme.equalsIgnoreCase("http") || scheme.equalsIgnoreCase("https"))) {
            throw new DialRefusedException("Provider URL must be http or https");
        }
        if (uri.getUserInfo() != null && !uri.getUserInfo().isBlank()) {
            throw new DialRefusedException("Provider URL must not include credentials");
        }
        String host = uri.getHost();
        if (host == null || host.isBlank()) {
            throw new DialRefusedException("Provider URL has no host");
        }
        if (!com.studioquack.sqs.config.HostAllowlists.permitsAiHost(host)) {
            throw new DialRefusedException("Provider host is not allowed");
        }
        if (uri.getPort() == DENIED_DAEMON_PORT) {
            throw new DialRefusedException("Provider port is not allowed");
        }
        return resolveVerifiedHost(host);
    }

    /** Resolves {@code host} once, verifies every resolved IP is allowed, and returns a pinned IP. */
    public static InetAddress resolveVerifiedHost(String host) throws DialRefusedException {
        if (host == null || host.isBlank()) {
            throw new DialRefusedException("Provider URL has no host");
        }
        String clean = stripBrackets(host.trim());
        InetAddress[] addrs;
        try {
            addrs = isIpLiteral(clean)
                    ? new InetAddress[]{InetAddress.getByName(clean)}
                    : dnsLookup.lookup(clean);
        } catch (UnknownHostException e) {
            throw new DialRefusedException("Provider host is unresolvable");
        }
        if (addrs == null || addrs.length == 0) {
            throw new DialRefusedException("Provider host is unresolvable");
        }
        boolean literalLoopback = isLiteralLoopbackName(clean);
        for (InetAddress a : addrs) {
            if (a.isLoopbackAddress()) {
                if (!literalLoopback) {
                    throw new DialRefusedException("Provider host is not allowed (" + a.getHostAddress() + ")");
                }
                continue;
            }
            if (blocked(a)) {
                throw new DialRefusedException("Provider host is not allowed (" + a.getHostAddress() + ")");
            }
        }
        return addrs[0];
    }

    static boolean isLiteralLoopbackName(String host) {
        if (host == null) {
            return false;
        }
        String h = stripBrackets(host.trim());
        return "localhost".equalsIgnoreCase(h) || "127.0.0.1".equals(h) || "::1".equals(h);
    }

    static boolean isIpLiteral(String rawHost) {
        if (rawHost == null || rawHost.isBlank()) {
            return false;
        }
        String h = stripBrackets(rawHost.trim());
        if (h.indexOf(':') >= 0) {
            return true;
        }
        int dots = 0;
        int partLen = 0;
        for (int i = 0; i < h.length(); i++) {
            char c = h.charAt(i);
            if (c == '.') {
                if (partLen == 0 || partLen > 3) {
                    return false;
                }
                dots++;
                partLen = 0;
            } else if (c >= '0' && c <= '9') {
                partLen++;
            } else {
                return false;
            }
        }
        return dots == 3 && partLen >= 1 && partLen <= 3;
    }

    private static String stripBrackets(String host) {
        if (host.length() >= 2 && host.startsWith("[") && host.endsWith("]")) {
            return host.substring(1, host.length() - 1);
        }
        return host;
    }

    static boolean blocked(InetAddress a) {
        if (a.isAnyLocalAddress() || a.isLinkLocalAddress() || a.isSiteLocalAddress()
                || a.isMulticastAddress()) {
            return true;
        }
        byte[] b = a.getAddress();
        if (a instanceof Inet4Address && b.length == 4) {
            if (blockedV4(b[0] & 0xff, b[1] & 0xff, b[2] & 0xff, b[3] & 0xff)) {
                return true;
            }
        }
        if (a instanceof Inet6Address && b.length == 16) {
            if ((b[0] & 0xfe) == 0xfc) {
                return true;
            }
            if (is6to4(b) || isTeredo(b) || isNat64(b)) {
                return true;
            }
            byte[] embedded = embeddedV4(b);
            if (embedded != null) {
                try {
                    InetAddress v4 = InetAddress.getByAddress(embedded);
                    if (blocked(v4) || v4.isLoopbackAddress()) {
                        return true;
                    }
                } catch (UnknownHostException ignored) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean blockedV4(int o0, int o1, int o2, int o3) {
        if (o0 == 100 && o1 >= 64 && o1 <= 127) {
            return true;
        }
        if (o0 == 0) {
            return true;
        }
        if (o0 == 168 && o1 == 63 && o2 == 129 && o3 == 16) {
            return true;
        }
        if (o0 == 198 && (o1 == 18 || o1 == 19)) {
            return true;
        }
        return o0 == 192 && o1 == 0 && o2 == 0;
    }

    private static boolean is6to4(byte[] b) {
        return (b[0] & 0xff) == 0x20 && (b[1] & 0xff) == 0x02;
    }

    private static boolean isTeredo(byte[] b) {
        return (b[0] & 0xff) == 0x20 && (b[1] & 0xff) == 0x01
                && b[2] == 0 && b[3] == 0;
    }

    /** {@code 64:ff9b::/96} and {@code 64:ff9b:1::/48}. */
    private static boolean isNat64(byte[] b) {
        if ((b[0] & 0xff) != 0x00 || (b[1] & 0xff) != 0x64
                || (b[2] & 0xff) != 0xff || (b[3] & 0xff) != 0x9b) {
            return false;
        }
        if (b[4] == 0 && (b[5] & 0xff) == 1) {
            return true;
        }
        for (int i = 4; i < 12; i++) {
            if (b[i] != 0) {
                return false;
            }
        }
        return true;
    }

    /** IPv4-mapped, IPv4-compatible, or a 6to4/NAT64 embedded address. */
    private static byte[] embeddedV4(byte[] b) {
        if (isIpv4Mapped(b) || isIpv4Compatible(b)) {
            return new byte[]{b[12], b[13], b[14], b[15]};
        }
        if (is6to4(b)) {
            return new byte[]{b[2], b[3], b[4], b[5]};
        }
        if (isNat64(b) && b[4] == 0 && b[5] == 0) {
            return new byte[]{b[12], b[13], b[14], b[15]};
        }
        return null;
    }

    private static boolean isIpv4Compatible(byte[] b) {
        for (int i = 0; i < 12; i++) {
            if (b[i] != 0) {
                return false;
            }
        }
        return (b[12] | b[13] | b[14] | b[15]) != 0;
    }

    private static boolean isIpv4Mapped(byte[] b) {
        for (int i = 0; i < 10; i++) {
            if (b[i] != 0) {
                return false;
            }
        }
        return (b[10] & 0xff) == 0xff && (b[11] & 0xff) == 0xff;
    }

    /** Bounded byte-array body handler that cancels the HTTP stream immediately on overflow. */
    public static HttpResponse.BodyHandler<byte[]> boundedByteArrayHandler(int maxBytes) {
        return info -> new BoundedByteSubscriber(maxBytes);
    }

    /** Bounded UTF-8 string body handler that cancels the HTTP stream immediately on overflow. */
    public static HttpResponse.BodyHandler<String> boundedStringHandler(int maxBytes) {
        return info -> HttpResponse.BodySubscribers.mapping(
                new BoundedByteSubscriber(maxBytes),
                bytes -> new String(bytes, StandardCharsets.UTF_8));
    }

    public static final class DialRefusedException extends IOException {
        public DialRefusedException(String message) {
            super(message);
        }
    }

    public static final class ResponseTooLargeException extends IOException {
        public ResponseTooLargeException(int maxBytes) {
            super("Provider response exceeded limit of " + maxBytes + " bytes");
        }
    }

    private static VerifiedDialTunnel ensureTunnel() {
        VerifiedDialTunnel t = sharedTunnel;
        if (t != null) {
            return t;
        }
        synchronized (ProviderDialGuard.class) {
            if (sharedTunnel == null) {
                try {
                    sharedTunnel = new VerifiedDialTunnel();
                } catch (IOException e) {
                    throw new IllegalStateException("Failed to start local verified dial tunnel", e);
                }
            }
            return sharedTunnel;
        }
    }

    private static final class GuardedProxySelector extends ProxySelector {
        private final Proxy tunnelProxy;

        private GuardedProxySelector(int localPort) {
            this.tunnelProxy = new Proxy(Proxy.Type.HTTP, new InetSocketAddress("127.0.0.1", localPort));
        }

        @Override
        public List<Proxy> select(URI uri) {
            if (uri == null || uri.getHost() == null) {
                return List.of(Proxy.NO_PROXY);
            }
            // Numeric IP literals never trigger DNS resolution, so direct dial has zero rebinding window.
            if (isIpLiteral(uri.getHost())) {
                return List.of(Proxy.NO_PROXY);
            }
            return List.of(tunnelProxy);
        }

        @Override
        public void connectFailed(URI uri, SocketAddress sa, IOException ioe) {
            // Surfaced directly to caller.
        }
    }

    /**
     * Loopback-only HTTP/1.1 + {@code CONNECT} forwarder that dials exclusively via
     * {@link #resolveVerifiedHost(String)} -> {@code new InetSocketAddress(InetAddress, port)}.
     */
    private static final class VerifiedDialTunnel {
        private final ServerSocket server;
        private final ExecutorService relayPool = Executors.newVirtualThreadPerTaskExecutor();
        /** Per-JVM proxy credential. Never log this value. */
        private final byte[] proxyToken;
        private final byte[] expectedBasic;

        private VerifiedDialTunnel() throws IOException {
            byte[] token = new byte[32];
            new SecureRandom().nextBytes(token);
            this.proxyToken = token;
            String userPass = "dial:" + Base64.getEncoder().encodeToString(token);
            this.expectedBasic = ("Basic " + Base64.getEncoder().encodeToString(
                    userPass.getBytes(StandardCharsets.US_ASCII))).getBytes(StandardCharsets.US_ASCII);
            this.server = new ServerSocket(0, 64, InetAddress.getLoopbackAddress());
            Thread.ofVirtual().name("sq-provider-dial-guard-accept")
                    .start(this::acceptLoop);
        }

        Authenticator proxyAuthenticator() {
            char[] password = Base64.getEncoder().encodeToString(proxyToken).toCharArray();
            return new Authenticator() {
                @Override
                protected PasswordAuthentication getPasswordAuthentication() {
                    if (getRequestorType() == RequestorType.PROXY) {
                        return new PasswordAuthentication("dial", password);
                    }
                    return null;
                }
            };
        }

        private boolean authorized(String headerValue) {
            if (headerValue == null) {
                return false;
            }
            byte[] presented = headerValue.trim().getBytes(StandardCharsets.US_ASCII);
            return MessageDigest.isEqual(expectedBasic, presented);
        }

        int port() {
            return server.getLocalPort();
        }

        private void acceptLoop() {
            while (!server.isClosed()) {
                try {
                    Socket client = server.accept();
                    relayPool.submit(() -> handleClient(client));
                } catch (IOException closed) {
                    if (server.isClosed()) {
                        return;
                    }
                }
            }
        }

        private void handleClient(Socket client) {
            try (Socket c = client) {
                c.setTcpNoDelay(true);
                c.setSoTimeout(TUNNEL_HANDSHAKE_TIMEOUT_MS);
                InputStream clientIn = c.getInputStream();
                OutputStream clientOut = c.getOutputStream();
                String reqLine = readLine(clientIn);
                if (reqLine == null || reqLine.isEmpty()) {
                    return;
                }
                int sp1 = reqLine.indexOf(' ');
                int sp2 = sp1 < 0 ? -1 : reqLine.indexOf(' ', sp1 + 1);
                if (sp1 <= 0 || sp2 <= sp1 + 1) {
                    writeSimpleStatus(clientOut, 400, "Bad Request");
                    return;
                }
                String method = reqLine.substring(0, sp1).trim();
                String target = reqLine.substring(sp1 + 1, sp2).trim();
                String version = reqLine.substring(sp2 + 1).trim();

                if ("CONNECT".equalsIgnoreCase(method)) {
                    handleConnectTunnel(c, clientIn, clientOut, target);
                } else {
                    handlePlainHttpForward(c, clientIn, clientOut, method, target, version);
                }
            } catch (IOException ignored) {
                // Closed or aborted by caller.
            }
        }

        private void handleConnectTunnel(Socket client, InputStream clientIn, OutputStream clientOut,
                                         String authority) throws IOException {
            int headers = 0;
            String proxyAuth = null;
            while (true) {
                String h = readLine(clientIn);
                if (h == null || h.isEmpty()) {
                    break;
                }
                if (++headers > MAX_HEADER_LINES) {
                    writeSimpleStatus(clientOut, 400, "Bad Request");
                    return;
                }
                if (h.regionMatches(true, 0, "Proxy-Authorization:", 0, "Proxy-Authorization:".length())) {
                    proxyAuth = h.substring("Proxy-Authorization:".length()).trim();
                }
            }
            if (!authorized(proxyAuth)) {
                writeSimpleStatus(clientOut, 407, "Proxy Authentication Required");
                return;
            }
            HostPort hp = parseAuthority(authority);
            if (hp == null) {
                writeSimpleStatus(clientOut, 400, "Bad Request");
                return;
            }
            if (hp.port() == DENIED_DAEMON_PORT) {
                writeSimpleStatus(clientOut, 403, "Forbidden");
                return;
            }
            InetAddress verified;
            try {
                verified = resolveVerifiedHost(hp.host());
            } catch (DialRefusedException refused) {
                writeSimpleStatus(clientOut, 403, "Forbidden");
                return;
            }
            try (Socket upstream = new Socket()) {
                upstream.setTcpNoDelay(true);
                upstream.connect(new InetSocketAddress(verified, hp.port()), TUNNEL_CONNECT_TIMEOUT_MS);
                client.setSoTimeout(0);
                clientOut.write("HTTP/1.1 200 Connection Established\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                clientOut.flush();
                relayBidirectional(client, clientIn, clientOut, upstream);
            } catch (IOException connectErr) {
                writeSimpleStatus(clientOut, 502, "Bad Gateway");
            }
        }

        private void handlePlainHttpForward(Socket client, InputStream clientIn, OutputStream clientOut,
                                            String method, String rawTarget, String version) throws IOException {
            URI uri;
            try {
                uri = URI.create(rawTarget);
            } catch (IllegalArgumentException bad) {
                writeSimpleStatus(clientOut, 400, "Bad Request");
                return;
            }
            if (!"http".equalsIgnoreCase(uri.getScheme()) || uri.getHost() == null) {
                writeSimpleStatus(clientOut, 400, "Bad Request");
                return;
            }
            InetAddress verified;
            try {
                verified = resolveVerifiedAddress(uri);
            } catch (DialRefusedException refused) {
                writeSimpleStatus(clientOut, 403, "Forbidden");
                return;
            }
            int port = uri.getPort() > 0 ? uri.getPort() : 80;
            String originPath = uri.getRawPath();
            if (originPath == null || originPath.isEmpty()) {
                originPath = "/";
            }
            if (uri.getRawQuery() != null && !uri.getRawQuery().isEmpty()) {
                originPath = originPath + "?" + uri.getRawQuery();
            }
            StringBuilder forwardedHeaders = new StringBuilder(256);
            forwardedHeaders.append(method).append(' ').append(originPath).append(' ').append(version).append("\r\n");
            int headers = 0;
            String proxyAuth = null;
            while (true) {
                String h = readLine(clientIn);
                if (h == null || h.isEmpty()) {
                    break;
                }
                if (++headers > MAX_HEADER_LINES) {
                    writeSimpleStatus(clientOut, 400, "Bad Request");
                    return;
                }
                String lower = h.toLowerCase(Locale.ROOT);
                if (lower.startsWith("proxy-authorization:")) {
                    proxyAuth = h.substring("Proxy-Authorization:".length()).trim();
                    continue;
                }
                if (lower.startsWith("proxy-connection:") || lower.startsWith("connection:")) {
                    continue;
                }
                forwardedHeaders.append(h).append("\r\n");
            }
            if (!authorized(proxyAuth)) {
                writeSimpleStatus(clientOut, 407, "Proxy Authentication Required");
                return;
            }
            forwardedHeaders.append("Connection: close\r\n\r\n");

            try (Socket upstream = new Socket()) {
                upstream.setTcpNoDelay(true);
                upstream.connect(new InetSocketAddress(verified, port), TUNNEL_CONNECT_TIMEOUT_MS);
                client.setSoTimeout(0);
                OutputStream upOut = upstream.getOutputStream();
                upOut.write(forwardedHeaders.toString().getBytes(StandardCharsets.ISO_8859_1));
                upOut.flush();
                relayBidirectional(client, clientIn, clientOut, upstream);
            } catch (IOException connectErr) {
                writeSimpleStatus(clientOut, 502, "Bad Gateway");
            }
        }

        private void relayBidirectional(Socket client, InputStream clientIn, OutputStream clientOut,
                                        Socket upstream) throws IOException {
            InputStream upIn = upstream.getInputStream();
            OutputStream upOut = upstream.getOutputStream();
            CompletableFuture<Void> c2u = CompletableFuture.runAsync(() -> {
                try {
                    byte[] buf = new byte[8192];
                    int n;
                    while ((n = clientIn.read(buf)) != -1) {
                        upOut.write(buf, 0, n);
                        upOut.flush();
                    }
                    upstream.shutdownOutput();
                } catch (IOException ignored) {
                    closeQuietly(upstream);
                }
            }, relayPool);
            try {
                byte[] buf = new byte[8192];
                int n;
                while ((n = upIn.read(buf)) != -1) {
                    clientOut.write(buf, 0, n);
                    clientOut.flush();
                }
            } finally {
                closeQuietly(upstream);
                closeQuietly(client);
                c2u.cancel(true);
            }
        }

        private static HostPort parseAuthority(String authority) {
            if (authority == null || authority.isBlank()) {
                return null;
            }
            String host;
            String portPart;
            if (authority.startsWith("[")) {
                int close = authority.indexOf(']');
                if (close <= 1 || close + 2 > authority.length() || authority.charAt(close + 1) != ':') {
                    return null;
                }
                host = authority.substring(1, close);
                portPart = authority.substring(close + 2);
            } else {
                int colon = authority.lastIndexOf(':');
                if (colon <= 0 || colon == authority.length() - 1) {
                    return null;
                }
                host = authority.substring(0, colon);
                portPart = authority.substring(colon + 1);
            }
            try {
                int p = Integer.parseInt(portPart);
                return (p >= 1 && p <= 65535) ? new HostPort(host, p) : null;
            } catch (NumberFormatException e) {
                return null;
            }
        }

        private static String readLine(InputStream in) throws IOException {
            ByteArrayOutputStream buf = new ByteArrayOutputStream(128);
            int prev = 0;
            int b;
            while ((b = in.read()) != -1) {
                if (b == '\n') {
                    byte[] raw = buf.toByteArray();
                    int len = (prev == '\r' && raw.length > 0) ? raw.length - 1 : raw.length;
                    return new String(raw, 0, len, StandardCharsets.ISO_8859_1);
                }
                buf.write(b);
                prev = b;
                if (buf.size() > 8192) {
                    throw new IOException("HTTP line too long");
                }
            }
            return buf.size() == 0 ? null : buf.toString(StandardCharsets.ISO_8859_1);
        }

        private static void writeSimpleStatus(OutputStream out, int code, String reason) {
            try {
                String challenge = code == 407
                        ? "Proxy-Authenticate: Basic realm=\"dial\"\r\n" : "";
                String resp = "HTTP/1.1 " + code + " " + reason
                        + "\r\n" + challenge + "Content-Length: 0\r\nConnection: close\r\n\r\n";
                out.write(resp.getBytes(StandardCharsets.US_ASCII));
                out.flush();
            } catch (IOException ignored) {
                // peer already closed
            }
        }

        private static void closeQuietly(Socket s) {
            try {
                s.close();
            } catch (IOException ignored) {
                // best-effort
            }
        }

        private record HostPort(String host, int port) {
        }
    }

    private static final class BoundedByteSubscriber implements HttpResponse.BodySubscriber<byte[]> {
        private final int maxBytes;
        private final CompletableFuture<byte[]> result = new CompletableFuture<>();
        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        private Flow.Subscription subscription;
        private long totalBytes;
        private boolean overflowed;

        private BoundedByteSubscriber(int maxBytes) {
            this.maxBytes = maxBytes;
        }

        @Override
        public CompletionStage<byte[]> getBody() {
            return result;
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            if (this.subscription != null) {
                subscription.cancel();
                return;
            }
            this.subscription = subscription;
            subscription.request(Long.MAX_VALUE);
        }

        @Override
        public void onNext(List<ByteBuffer> item) {
            if (overflowed || result.isDone()) {
                return;
            }
            for (ByteBuffer bb : item) {
                int rem = bb.remaining();
                if (rem <= 0) {
                    continue;
                }
                if (totalBytes + rem > maxBytes) {
                    overflowed = true;
                    if (subscription != null) {
                        subscription.cancel();
                    }
                    result.completeExceptionally(new ResponseTooLargeException(maxBytes));
                    return;
                }
                byte[] chunk = new byte[rem];
                bb.get(chunk);
                buffer.write(chunk, 0, rem);
                totalBytes += rem;
            }
        }

        @Override
        public void onError(Throwable throwable) {
            if (!overflowed) {
                result.completeExceptionally(throwable);
            }
        }

        @Override
        public void onComplete() {
            if (!overflowed) {
                result.complete(buffer.toByteArray());
            }
        }
    }
}
