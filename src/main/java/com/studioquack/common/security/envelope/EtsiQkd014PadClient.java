package com.studioquack.common.security.envelope;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;

/**
 * ETSI GS QKD 014 key delivery over {@code enc_keys} and {@code dec_keys}.
 * A non-loopback cleartext URI is refused. Response bodies are not logged.
 */
public final class EtsiQkd014PadClient {

    private static final int MAX_KEYS = 128;
    private static final int MIN_SIZE_BITS = 64;
    private static final int MAX_SIZE_BITS = 8192;
    private static final int MAX_BODY_CHARS = 1_048_576;

    private final URI keyApiBase;
    private final HttpClient http;

    public EtsiQkd014PadClient(URI keyApiBase) {
        this(keyApiBase, HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build());
    }

    public EtsiQkd014PadClient(URI keyApiBase, HttpClient http) {
        if (http == null) {
            throw new IllegalArgumentException("http");
        }
        this.keyApiBase = requireBase(keyApiBase);
        this.http = http;
    }

    public List<QkdKey> encKeys(String slaveSaeId, int number, int sizeBits) throws IOException, InterruptedException {
        requireSae(slaveSaeId);
        requireCount(number, sizeBits);
        String body = "{\"number\":" + number + ",\"size\":" + sizeBits + "}";
        return post(slaveSaeId, "enc_keys", body);
    }

    public List<QkdKey> decKeys(String masterSaeId, List<String> keyIds) throws IOException, InterruptedException {
        requireSae(masterSaeId);
        if (keyIds == null || keyIds.isEmpty() || keyIds.size() > MAX_KEYS) {
            throw new IllegalArgumentException("key id count refused");
        }
        StringBuilder body = new StringBuilder("{\"key_IDs\":[");
        for (int i = 0; i < keyIds.size(); i++) {
            requireKeyId(keyIds.get(i));
            if (i > 0) {
                body.append(',');
            }
            body.append("{\"key_ID\":\"").append(keyIds.get(i)).append("\"}");
        }
        body.append("]}");
        return post(masterSaeId, "dec_keys", body.toString());
    }

    private List<QkdKey> post(String saeId, String action, String body) throws IOException, InterruptedException {
        URI uri = URI.create(keyApiBase.toString() + "/" + saeId + "/" + action);
        HttpRequest request = HttpRequest.newBuilder(uri)
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (response.statusCode() != 200) {
            throw new IOException("qkd key request refused");
        }
        String raw = response.body();
        if (raw == null || raw.length() > MAX_BODY_CHARS) {
            throw new IOException("qkd response refused");
        }
        return parseKeys(raw);
    }

    static List<QkdKey> parseKeys(String json) throws IOException {
        List<QkdKey> keys = new ArrayList<>();
        int cursor = 0;
        while (cursor < json.length()) {
            int idAt = json.indexOf("\"key_ID\"", cursor);
            if (idAt < 0) {
                break;
            }
            String keyId = readStringValue(json, idAt + "\"key_ID\"".length());
            int nextId = json.indexOf("\"key_ID\"", idAt + "\"key_ID\"".length());
            int keyAt = json.indexOf("\"key\"", idAt + "\"key_ID\"".length());
            if (keyAt < 0 || (nextId >= 0 && keyAt > nextId)) {
                throw new IOException("qkd key missing");
            }
            String keyB64 = readStringValue(json, keyAt + "\"key\"".length());
            byte[] raw;
            try {
                raw = Base64.getDecoder().decode(keyB64);
            } catch (IllegalArgumentException ex) {
                throw new IOException("qkd key encoding refused", ex);
            }
            if (raw.length == 0) {
                throw new IOException("qkd key empty");
            }
            keys.add(new QkdKey(keyId, raw));
            cursor = keyAt + 5;
            if (keys.size() > MAX_KEYS) {
                throw new IOException("qkd key count refused");
            }
        }
        if (keys.isEmpty()) {
            throw new IOException("qkd response contained no keys");
        }
        return List.copyOf(keys);
    }

    private static String readStringValue(String json, int from) throws IOException {
        int colon = json.indexOf(':', from);
        if (colon < 0) {
            throw new IOException("qkd response refused");
        }
        int quote = json.indexOf('"', colon + 1);
        if (quote < 0) {
            throw new IOException("qkd response refused");
        }
        StringBuilder value = new StringBuilder();
        for (int i = quote + 1; i < json.length(); i++) {
            char c = json.charAt(i);
            if (c == '\\') {
                throw new IOException("qkd escape refused");
            }
            if (c == '"') {
                if (value.isEmpty() || value.length() > 4096) {
                    throw new IOException("qkd field length refused");
                }
                return value.toString();
            }
            value.append(c);
        }
        throw new IOException("qkd response refused");
    }

    private static URI requireBase(URI base) {
        if (base == null || base.getScheme() == null || base.getHost() == null || base.getRawQuery() != null
                || base.getUserInfo() != null) {
            throw new IllegalArgumentException("qkd base uri refused");
        }
        String scheme = base.getScheme().toLowerCase(Locale.ROOT);
        if (!"https".equals(scheme)) {
            boolean loopback = "http".equals(scheme)
                    && ("localhost".equalsIgnoreCase(base.getHost()) || "127.0.0.1".equals(base.getHost()));
            if (!loopback) {
                throw new IllegalArgumentException("qkd cleartext uri refused");
            }
        }
        String text = base.toString();
        if (text.endsWith("/")) {
            text = text.substring(0, text.length() - 1);
        }
        return URI.create(text);
    }

    private static void requireSae(String saeId) {
        if (saeId == null || !saeId.matches("[A-Za-z0-9._-]{1,128}")) {
            throw new IllegalArgumentException("sae id refused");
        }
    }

    private static void requireKeyId(String keyId) {
        if (keyId == null || !keyId.matches("[A-Za-z0-9._-]{1,128}")) {
            throw new IllegalArgumentException("key id refused");
        }
    }

    private static void requireCount(int number, int sizeBits) {
        if (number < 1 || number > MAX_KEYS || sizeBits < MIN_SIZE_BITS || sizeBits > MAX_SIZE_BITS
                || (sizeBits % 8) != 0) {
            throw new IllegalArgumentException("qkd key size refused");
        }
    }

    /** One delivered key. {@code key} is raw bytes, not logged by this client. */
    public record QkdKey(String keyId, byte[] key) {
    }
}
