package com.studioquack.common.security.tls;

import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.jsse.provider.BouncyCastleJsseProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSession;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.security.Provider;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * TLS 1.3 hybrid key-exchange helper for StudioQuack private-network application
 * legs ({@code :9876}, {@code :8443}, hub {@code :5005}, platform dispatch TLS).
 *
 * <p>JDK 25 SunJSSE accepts {@code X25519MLKEM768} on {@link SSLParameters#setNamedGroups}
 * and silently drops it. BouncyCastle JSSE implements the group; this helper
 * constructs BCJSSE {@link SSLContext}s bound to a {@link BouncyCastleProvider}
 * instance that is <em>not</em> inserted into the JVM-global provider list
 * (bc-java #2252: a JDK ML-KEM crypto provider disables the hybrid group).
 * Other TLS in the process (LLM providers, Stripe, Azure SDK, Docling, public
 * downloads) keeps SunJSSE.
 */
public final class HybridTls {

    /** IANA / BCJSSE name for the TLS 1.3 X25519 + ML-KEM-768 hybrid group. */
    public static final String HYBRID_GROUP = "X25519MLKEM768";

    /**
     * Groups advertised on our overlay contexts: hybrid first, then classic
     * fallback so a peer without BCJSSE still connects.
     */
    public static final String[] NAMED_GROUPS = {
            HYBRID_GROUP, "x25519", "secp256r1"
    };

    /** Protocol offer when strict post-quantum mode is off. TLS 1.3 is first. */
    public static final String[] TLS13_FIRST = {"TLSv1.3", "TLSv1.2"};

    /** Protocol offer when strict post-quantum mode is on. */
    public static final String[] STRICT_TLS13 = {"TLSv1.3"};

    /** TLS 1.3 AEAD suites with a 256-bit key. */
    public static final String[] TLS13_AEAD_256 = {
            "TLS_AES_256_GCM_SHA384",
            "TLS_CHACHA20_POLY1305_SHA256"
    };

    /**
     * BCJSSE omits stand-alone ML-DSA from its default signature-scheme list, so an
     * ML-DSA leaf is not a selectable credential and the handshake fails closed.
     */
    private static final String[] ML_DSA_SIGNATURE_SCHEMES = {
            "mldsa65", "mldsa44", "mldsa87"
    };

    /**
     * Classical schemes from the BCJSSE default list. {@code getSignatureSchemes()}
     * stays null until set, and a non-null list replaces that default.
     */
    private static final String[] CLASSICAL_SIGNATURE_SCHEMES = {
            "ed25519",
            "ed448",
            "ecdsa_secp256r1_sha256",
            "ecdsa_secp384r1_sha384",
            "ecdsa_secp521r1_sha512",
            "ecdsa_brainpoolP256r1tls13_sha256",
            "ecdsa_brainpoolP384r1tls13_sha384",
            "ecdsa_brainpoolP512r1tls13_sha512",
            "rsa_pss_pss_sha256",
            "rsa_pss_pss_sha384",
            "rsa_pss_pss_sha512",
            "rsa_pss_rsae_sha256",
            "rsa_pss_rsae_sha384",
            "rsa_pss_rsae_sha512",
            "rsa_pkcs1_sha256",
            "rsa_pkcs1_sha384",
            "rsa_pkcs1_sha512"
    };

    private static final String CLIENT_SIGNATURE_SCHEMES = "jdk.tls.client.SignatureSchemes";
    private static final String SERVER_SIGNATURE_SCHEMES = "jdk.tls.server.SignatureSchemes";
    private static final Object SIGNATURE_SCHEME_LOCK = new Object();

    /**
     * Receives the negotiated group name when that group is known and does not contain ML-KEM.
     * Empty until a caller installs a consumer.
     */
    public static final AtomicReference<Consumer<String>> PQ_DOWNGRADE = new AtomicReference<>();

    private static final Logger LOG = LoggerFactory.getLogger(HybridTls.class);

    /** Crypto provider for the BCJSSE context only — never registered globally. */
    private static final BouncyCastleProvider CRYPTO;
    /** JSSE provider bound to {@link #CRYPTO}; not inserted into {@code Security}. */
    private static final Provider JSSE;
    private static final boolean AVAILABLE;

    /** Env ids already logged at INFO for {@code net.tls group=… env=…}. */
    private static final Set<String> LOGGED_ENVS = ConcurrentHashMap.newKeySet();

    static {
        try {
            // Freeze platform JSSE signature-scheme defaults before a context init sets the property.
            SSLContext.getInstance("TLS");
        } catch (Exception ignored) {
            // Platform JSSE is absent; BCJSSE contexts still set the property themselves.
        }
        BouncyCastleProvider crypto = null;
        Provider jsse = null;
        boolean ok = false;
        try {
            crypto = new BouncyCastleProvider();
            // Bind BC crypto to this JSSE instance (do not Security.insertProviderAt).
            jsse = new BouncyCastleJsseProvider(crypto);
            SSLContext probe = SSLContext.getInstance("TLSv1.3", jsse);
            probe.init(null, null, new SecureRandom());
            ok = supportsHybrid(probe);
        } catch (Throwable ignored) {
            // available() is false; newContext fails closed.
        }
        CRYPTO = crypto;
        JSSE = jsse;
        AVAILABLE = ok;
    }

    private HybridTls() {
    }

    /**
     * {@code true} when BCJSSE is constructible and accepts {@link #HYBRID_GROUP}.
     */
    public static boolean available() {
        // CRYPTO is the BC instance JSSE is bound to; both must stay alive.
        return AVAILABLE && CRYPTO != null && JSSE != null;
    }

    /**
     * BC crypto provider this JSSE is bound to, or null when construction failed.
     */
    public static Provider cryptoProvider() {
        return CRYPTO;
    }

    /**
     * Key managers for a BCJSSE context, from BCJSSE's OWN {@code KeyManagerFactory}.
     *
     * <p>Never hand BCJSSE a SunJSSE ({@code KeyManagerFactory.getDefaultAlgorithm()})
     * key manager: BCJSSE imports it but cannot select an <b>EC</b> credential through
     * it and refuses every cipher suite with {@code handshake_failure(40)} — "found no
     * selectable cipher suite". RSA keys happen to work, which is why this went
     * unnoticed until the EC mesh leaf (Sep 2026: cross-env LLM calls → 502 →
     * {@code Error_PeerUnreachable}). Every {@link #newContext} caller that presents a
     * certificate must build its key managers here.
     */
    public static KeyManager[] keyManagers(java.security.KeyStore keyStore, char[] password) {
        if (JSSE == null) {
            throw new IllegalStateException(
                    "hybrid TLS: BouncyCastle JSSE is not available on this classpath");
        }
        try {
            javax.net.ssl.KeyManagerFactory kmf = javax.net.ssl.KeyManagerFactory.getInstance("PKIX", JSSE);
            kmf.init(keyStore, password);
            return kmf.getKeyManagers();
        } catch (Exception ex) {
            throw new IllegalStateException("hybrid TLS: failed to build BCJSSE key managers", ex);
        }
    }

    /**
     * Trust managers for a BCJSSE context, from BCJSSE's own {@code TrustManagerFactory}.
     *
     * <p>SunJSSE {@code TrustManagerFactory.getInstance("PKIX")} rejects a Bouncy Castle
     * ML-DSA certificate during path validation. PKIX callers must build trust managers
     * here, the same way {@link #keyManagers} builds key managers.
     */
    public static javax.net.ssl.TrustManager[] trustManagers(java.security.KeyStore trustStore) {
        if (JSSE == null) {
            throw new IllegalStateException(
                    "hybrid TLS: BouncyCastle JSSE is not available on this classpath");
        }
        try {
            javax.net.ssl.TrustManagerFactory tmf =
                    javax.net.ssl.TrustManagerFactory.getInstance("PKIX", JSSE);
            tmf.init(trustStore);
            return tmf.getTrustManagers();
        } catch (Exception ex) {
            throw new IllegalStateException("hybrid TLS: failed to build BCJSSE trust managers", ex);
        }
    }

    /**
     * New TLSv1.3 context on BCJSSE. {@code kms}/{@code tms} may be {@code null}
     * (provider defaults). Does not change the JVM-global provider order.
     * Non-null {@code kms} must come from {@link #keyManagers} (see there).
     */
    public static SSLContext newContext(KeyManager[] kms, javax.net.ssl.TrustManager[] tms) {
        if (JSSE == null) {
            throw new IllegalStateException(
                    "hybrid TLS: BouncyCastle JSSE is not available on this classpath");
        }
        // java.net.http drops signature schemes, so context init reads ML-DSA from this property and then restores it.
        synchronized (SIGNATURE_SCHEME_LOCK) {
            String prevClient = System.getProperty(CLIENT_SIGNATURE_SCHEMES);
            String prevServer = System.getProperty(SERVER_SIGNATURE_SCHEMES);
            try {
                System.setProperty(CLIENT_SIGNATURE_SCHEMES, withMlDsaSchemes(prevClient));
                System.setProperty(SERVER_SIGNATURE_SCHEMES, withMlDsaSchemes(prevServer));
                SSLContext ctx = SSLContext.getInstance("TLSv1.3", JSSE);
                // Use BCJSSE's own PKIX trust manager when null; SunJSSE's trust manager throws on BCJSSE sessions.
                javax.net.ssl.TrustManager[] effectiveTms = tms != null ? tms : trustManagers(null);
                ctx.init(kms, effectiveTms, new SecureRandom());
                return ctx;
            } catch (Exception ex) {
                throw new IllegalStateException("hybrid TLS: failed to create BCJSSE context", ex);
            } finally {
                restoreProperty(CLIENT_SIGNATURE_SCHEMES, prevClient);
                restoreProperty(SERVER_SIGNATURE_SCHEMES, prevServer);
            }
        }
    }

    /**
     * Parameters with {@link #NAMED_GROUPS} (hybrid first) and {@link #TLS13_FIRST}.
     *
     * @param clientMode unused by JSSE named-group selection; kept so callers
     *                   document which side they configure
     */
    public static SSLParameters hybridParameters(SSLContext ctx, boolean clientMode) {
        return parameters(ctx, clientMode, NAMED_GROUPS);
    }

    /**
     * Requires TLS 1.3, {@link #HYBRID_GROUP}, and {@link #TLS13_AEAD_256} only.
     * Refuses a context that cannot advertise that set.
     */
    public static SSLParameters strictPqParameters(SSLContext ctx) {
        SSLParameters params = ctx != null ? ctx.getDefaultSSLParameters() : new SSLParameters();
        params.setProtocols(STRICT_TLS13.clone());
        params.setNamedGroups(new String[]{HYBRID_GROUP});
        restrictSuites(params, true);
        includeMlDsaSignatureSchemes(params);
        return params;
    }

    /**
     * {@code true} when the negotiated group name contains {@code MLKEM}.
     */
    public static boolean isPqNegotiated(SSLSession session) {
        String group = negotiatedGroup(session);
        return group.toUpperCase(Locale.ROOT).contains("MLKEM");
    }

    /**
     * Same as {@link #hybridParameters} with an explicit named-group list
     * (tests force {@link #HYBRID_GROUP} alone).
     */
    static SSLParameters parameters(SSLContext ctx, boolean clientMode, String[] namedGroups) {
        SSLParameters params = ctx != null ? ctx.getDefaultSSLParameters() : new SSLParameters();
        params.setProtocols(TLS13_FIRST.clone());
        String[] groups = namedGroups == null || namedGroups.length == 0
                ? NAMED_GROUPS : namedGroups.clone();
        try {
            params.setNamedGroups(groups);
        } catch (IllegalArgumentException ex) {
            // Hybrid-only lists must fail loudly (the handshake test proves
            // the group is real). Mixed lists may drop an unknown hybrid name.
            if (groups.length == 1 && HYBRID_GROUP.equalsIgnoreCase(groups[0])) {
                throw ex;
            }
            params.setNamedGroups(new String[]{"x25519", "secp256r1"});
        }
        restrictSuites(params, false);
        includeMlDsaSignatureSchemes(params);
        return params;
    }

    /**
     * Prepends ML-DSA signature schemes. A non-null scheme list replaces the BCJSSE
     * default, so classical schemes are kept when the parameters have none yet.
     */
    private static void includeMlDsaSignatureSchemes(SSLParameters params) {
        LinkedHashSet<String> schemes = new LinkedHashSet<>();
        for (String name : ML_DSA_SIGNATURE_SCHEMES) {
            schemes.add(name);
        }
        String[] current = params.getSignatureSchemes();
        if (current != null && current.length > 0) {
            for (String name : current) {
                if (name != null && !name.isBlank()) {
                    schemes.add(name);
                }
            }
        } else {
            for (String name : CLASSICAL_SIGNATURE_SCHEMES) {
                schemes.add(name);
            }
        }
        params.setSignatureSchemes(schemes.toArray(String[]::new));
    }

    /**
     * Returns {@code existing} with ML-DSA schemes present. A blank value becomes the
     * BCJSSE classical list plus ML-DSA.
     */
    private static String withMlDsaSchemes(String existing) {
        if (existing != null && existing.toLowerCase(Locale.ROOT).contains("mldsa65")) {
            return existing;
        }
        String prefix = String.join(",", ML_DSA_SIGNATURE_SCHEMES);
        if (existing == null || existing.isBlank()) {
            return prefix + "," + String.join(",", CLASSICAL_SIGNATURE_SCHEMES);
        }
        return prefix + "," + existing;
    }

    private static void restoreProperty(String key, String previous) {
        if (previous == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, previous);
        }
    }

    private static void restrictSuites(SSLParameters params, boolean tls13Only) {
        LinkedHashSet<String> allow = new LinkedHashSet<>();
        for (String suite : TLS13_AEAD_256) {
            allow.add(suite);
        }
        if (!tls13Only) {
            allow.add("TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384");
            allow.add("TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384");
            allow.add("TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256");
            allow.add("TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256");
        }
        String[] supported = params.getCipherSuites();
        ArrayList<String> chosen = new ArrayList<>();
        if (supported != null) {
            for (String name : allow) {
                for (String suite : supported) {
                    if (name.equals(suite)) {
                        chosen.add(name);
                        break;
                    }
                }
            }
        }
        if (tls13Only) {
            boolean aes256 = false;
            for (String suite : chosen) {
                if ("TLS_AES_256_GCM_SHA384".equals(suite)) {
                    aes256 = true;
                }
                if (suite.contains("128") || suite.contains("TLS_ECDHE") || suite.contains("TLSv1.2")) {
                    throw new IllegalStateException("hybrid TLS: strict mode refuses " + suite);
                }
            }
            if (!aes256) {
                throw new IllegalStateException("hybrid TLS: TLS_AES_256_GCM_SHA384 is required");
            }
        }
        if (chosen.isEmpty()) {
            throw new IllegalStateException("hybrid TLS: 256-bit AEAD suites are unavailable");
        }
        params.setCipherSuites(chosen.toArray(String[]::new));
    }

    /**
     * Best-effort negotiated group. BCJSSE exposes it via
     * {@code BCExtendedSSLSession} / {@code SecurityParameters#getNegotiatedGroup};
     * returns {@code unknown} when the provider does not surface it.
     */
    public static String negotiatedGroup(SSLSession session) {
        if (session == null) {
            return "unknown";
        }
        String fromValues = fromSessionValues(session);
        if (fromValues != null) {
            return fromValues;
        }
        Object current = session;
        for (int depth = 0; depth < 8 && current != null; depth++) {
            String found = namedGroupFrom(current);
            if (found != null) {
                return found;
            }
            current = unwrapDelegate(current);
        }
        return "unknown";
    }

    /**
     * Logs {@code net.tls group=<name> env=<id>} once per environment at INFO.
     * Ids and group names only — no host, cert, or payload.
     */
    public static void logNegotiatedOnce(SSLSession session, String envId) {
        if (envId == null || envId.isBlank()) {
            return;
        }
        String group = negotiatedGroup(session);
        if (knownNonPq(group)) {
            LOG.warn("net.tls pq-downgrade group={} env={}", group, envId);
            Consumer<String> callback = PQ_DOWNGRADE.get();
            if (callback != null) {
                callback.accept(group);
            }
        }
        if (!LOGGED_ENVS.add(envId)) {
            return;
        }
        LOG.info("net.tls group={} env={}", group, envId);
    }

    private static boolean knownNonPq(String group) {
        if (group == null || group.isBlank() || "unknown".equalsIgnoreCase(group)) {
            return false;
        }
        return !group.toUpperCase(Locale.ROOT).contains("MLKEM");
    }

    private static boolean supportsHybrid(SSLContext ctx) {
        try {
            SSLParameters supported = ctx.getSupportedSSLParameters();
            if (containsIgnoreCase(supported == null ? null : supported.getNamedGroups(), HYBRID_GROUP)) {
                return true;
            }
            SSLParameters p = ctx.getDefaultSSLParameters();
            p.setNamedGroups(new String[]{HYBRID_GROUP});
            return true;
        } catch (IllegalArgumentException ex) {
            return false;
        }
    }

    private static String fromSessionValues(SSLSession session) {
        try {
            String[] names = session.getValueNames();
            if (names == null) {
                return null;
            }
            for (String name : names) {
                if (name == null || !name.toLowerCase(Locale.ROOT).contains("group")) {
                    continue;
                }
                Object v = session.getValue(name);
                String mapped = stringifyGroup(v);
                if (mapped != null) {
                    return mapped;
                }
            }
        } catch (RuntimeException ignored) {
            // Session value enumeration is best-effort.
        }
        return null;
    }

    private static String namedGroupFrom(Object o) {
        for (String methodName : new String[]{"getNegotiatedNamedGroup", "getNegotiatedGroup"}) {
            try {
                Method m = o.getClass().getMethod(methodName);
                String mapped = stringifyGroup(m.invoke(o));
                if (mapped != null) {
                    return mapped;
                }
            } catch (ReflectiveOperationException ignored) {
                // Try the next name / fields.
            }
        }
        Class<?> c = o.getClass();
        while (c != null && c != Object.class) {
            for (Field f : c.getDeclaredFields()) {
                String fn = f.getName().toLowerCase(Locale.ROOT);
                String tn = f.getType().getName();
                boolean interesting = fn.contains("securityparameters")
                        || fn.contains("sessionparameters")
                        || tn.contains("SecurityParameters")
                        || tn.contains("SessionParameters");
                if (!interesting) {
                    continue;
                }
                try {
                    f.setAccessible(true);
                    Object inner = f.get(o);
                    if (inner != null && inner != o) {
                        String mapped = namedGroupFrom(inner);
                        if (mapped != null) {
                            return mapped;
                        }
                    }
                } catch (ReflectiveOperationException ignored) {
                    // Keep walking.
                }
            }
            c = c.getSuperclass();
        }
        return null;
    }

    private static Object unwrapDelegate(Object o) {
        for (String methodName : new String[]{"getSession", "unwrap", "getDelegate"}) {
            try {
                Method m = o.getClass().getMethod(methodName);
                Object inner = m.invoke(o);
                if (inner != null && inner != o) {
                    return inner;
                }
            } catch (ReflectiveOperationException ignored) {
                // Next unwrap name.
            }
        }
        return null;
    }

    private static String stringifyGroup(Object v) {
        if (v == null) {
            return null;
        }
        if (v instanceof String s) {
            return s.isBlank() ? null : s.trim();
        }
        if (v instanceof Integer n) {
            return n < 0 ? null : namedGroupName(n);
        }
        if (v instanceof Number n) {
            return namedGroupName(n.intValue());
        }
        String s = String.valueOf(v).trim();
        return s.isEmpty() || "null".equals(s) ? null : s;
    }

    private static String namedGroupName(int id) {
        try {
            Class<?> ng = Class.forName("org.bouncycastle.tls.NamedGroup");
            for (String methodName : new String[]{"getStandardName", "getName"}) {
                try {
                    Method m = ng.getMethod(methodName, int.class);
                    Object n = m.invoke(null, id);
                    if (n instanceof String s && !s.isBlank()) {
                        return s;
                    }
                } catch (NoSuchMethodException ignored) {
                    // Next spelling.
                }
            }
        } catch (ReflectiveOperationException ignored) {
            // Name table unavailable.
        }
        return null;
    }

    private static boolean containsIgnoreCase(String[] groups, String wanted) {
        if (groups == null) {
            return false;
        }
        for (String g : groups) {
            if (g != null && g.equalsIgnoreCase(wanted)) {
                return true;
            }
        }
        return false;
    }
}
