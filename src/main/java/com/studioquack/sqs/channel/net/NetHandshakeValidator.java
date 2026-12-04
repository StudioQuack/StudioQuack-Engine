package com.studioquack.sqs.channel.net;

import com.studioquack.sqs.channel.config.HttpsEndpointPolicy;
import com.studioquack.sqs.channel.wg.GrantedPeerDirectory;
import com.studioquack.sqs.entitlement.CrossEnvInboundGrant;
import com.studioquack.sqs.sandbox.egress.OverlayAddresses;
import com.studioquack.sqs.sandbox.reverse.NetworkRuleStore;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Fail-closed validation of a handshake v2 response BEFORE any field reaches a privileged sink. The handshake
 * is answered by the control plane, which the daemon's threat model treats as compromisable (A5) or spoofable
 * on-path (A2); every value that becomes {@code sq-net} argv, a TLS trust anchor, a firewall grant or a peer
 * address is therefore parsed and bounded here.
 */
public final class NetHandshakeValidator {

    public static final String ERROR_MALFORMED = "Error_MalformedHandshake";

    /**
     * RFC 1123 host name: labels of ≤63 alnum/hyphen chars, ≤253 total.
     */
    private static final Pattern HOSTNAME = Pattern.compile(
            "^(?=.{1,253}$)[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
                    + "(\\.[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*$");

    /**
     * Environment / cell identifiers: opaque tokens, never path or shell material.
     */
    private static final Pattern IDENT = Pattern.compile("^[A-Za-z0-9_-]{1,64}$");

    /**
     * Pre-auth keys: URL-safe token alphabet, bounded length.
     */
    private static final Pattern AUTH_KEY = Pattern.compile("^[A-Za-z0-9._:-]{8,512}$");

    /**
     * Grant scopes ({@code execute}, {@code llm}, …).
     */
    private static final Pattern SCOPE = Pattern.compile("^[a-z][a-z0-9_-]{0,31}$");

    private NetHandshakeValidator() {}

    /**
     * Bounds the SHAPE of every field (injection into argv / TLS trust / iptables / the peer directory).
     * {@code controlUrl} must be HTTPS except for loopback HTTP — see {@link #requireControlUrl}.
     *
     * @throws NetHandshakeException with {@link #ERROR_MALFORMED} on the first violation
     */
    public static void validate(NetHandshakeResult r) {
        if (r == null) {
            throw malformed("empty response");
        }
        requireNoControlChars("cellId", r.cellId());
        requireNoControlChars("envName", r.envName());
        requireControlUrl(r.controlUrl());
        requireAuthKey(r.authKey());
        requireHostname("hostname", r.hostname());
        requireHubs(r.hubAddresses());
        requirePeers(r.meshPeers());
        requireRules(r.networkRules(), r.outboundNetworkRules());
        requireCrossEnvInbound(r.crossEnvInbound());
        requireNoControlChars("meshToken", r.meshToken());
        requireNoControlChars("meshVerificationKey", r.meshVerificationKey());
        requirePemOrBlank("meshCaCertPem", r.meshCaCertPem());
        requirePemOrBlank("listenerCertPem", r.listenerCertPem());
        requireAllowedControlPlaneIps(r.allowedControlPlaneIps());
    }

    /**
     * Accepts a missing list. A present list must be host addresses in the overlay range or a private range,
     * with no wildcard and no prefix.
     */
    public static void requireAllowedControlPlaneIps(List<String> ips) {
        if (ips == null) {
            return;
        }
        if (ips.isEmpty() || ips.size() > 64) {
            throw malformed("allowedControlPlaneIps is empty or too long");
        }
        for (String raw : ips) {
            if (raw == null) {
                throw malformed("allowedControlPlaneIps entry is null");
            }
            requireNoControlChars("allowedControlPlaneIps", raw);
            String s = raw.trim();
            if (s.isEmpty() || s.indexOf('/') >= 0 || s.indexOf('*') >= 0 || s.indexOf(' ') >= 0
                    || "0.0.0.0".equals(s) || "::".equals(s)) {
                throw malformed("allowedControlPlaneIps rejects wildcards and prefixes");
            }
            if (!OverlayAddresses.isOverlayAddress(s) && !isPrivateHost(s)) {
                throw malformed("allowedControlPlaneIps entry is not an overlay or private address");
            }
        }
    }

    private static boolean isPrivateHost(String ip) {
        if (!OverlayAddresses.isIpv4Literal(ip)) {
            return false;
        }
        String[] p = ip.split("\\.");
        int a = Integer.parseInt(p[0]);
        int b = Integer.parseInt(p[1]);
        if (a == 10) {
            return true;
        }
        if (a == 192 && b == 168) {
            return true;
        }
        return a == 172 && b >= 16 && b <= 31;
    }

    /**
     * {@code true} when {@code hostname} is a value {@code sq-net --hostname=} may receive.
     */
    public static boolean validHostname(String hostname) {
        return hostname != null && HOSTNAME.matcher(hostname.trim()).matches();
    }

    /**
     * {@code true} when {@code id} is an environment / cell identifier the daemon will accept.
     */
    public static boolean validIdentifier(String id) {
        return id != null && IDENT.matcher(id.trim()).matches();
    }

    /**
     * Shape plus scheme: HTTPS, or HTTP only for {@code localhost} / {@code 127.0.0.1} / {@code::1}. A public or
     * RFC1918 {@code http} login server is refused — {@code sq-net up} must not register against an
     * unauthenticated coordinator.
     */
    private static void requireControlUrl(String raw) {
        if (blank(raw)) {
            return;
        }
        String s = raw.trim();
        requireNoControlChars("controlUrl", s);
        URI uri;
        try {
            uri = new URI(s);
        } catch (URISyntaxException ex) {
            throw malformed("controlUrl is not a URI");
        }
        if (blank(uri.getHost()) || uri.getRawUserInfo() != null || uri.getRawFragment() != null) {
            throw malformed("controlUrl must be scheme://host[:port][/path] without userinfo or fragment");
        }
        String httpsRefusal = HttpsEndpointPolicy.refusal(s);
        if (httpsRefusal != null) {
            throw malformed(httpsRefusal);
        }
    }

    private static void requireAuthKey(String raw) {
        if (blank(raw)) {
            return;
        }
        if (!AUTH_KEY.matcher(raw.trim()).matches()) {
            throw malformed("authKey has an unexpected shape");
        }
    }

    private static void requireHostname(String field, String raw) {
        if (blank(raw)) {
            throw malformed(field + " is blank");
        }
        if (!validHostname(raw)) {
            throw malformed(field + " is not a valid host name");
        }
    }

    /**
     * Refuses a hub that is not a literal address in {@code 100.64.0.0/10} or {@code fd7a:115c:a1e0::/48}.
     */
    public static void requireHubs(List<HubAddress> hubs) {
        if (hubs == null) {
            return;
        }
        for (HubAddress h : hubs) {
            if (h == null || !h.usable()) {
                throw malformed("hubAddresses entry unusable");
            }
            String addr = h.address().trim();
            if (!OverlayAddresses.isOverlayAddress(addr)) {
                throw malformed("hubAddresses entry is not an overlay address");
            }
            if (h.gatewayId() != null && !blank(h.gatewayId()) && !validIdentifier(h.gatewayId())) {
                throw malformed("hubAddresses gatewayId malformed");
            }
        }
    }

    private static void requirePeers(List<GrantedPeerDirectory.GrantedPeer> peers) {
        for (GrantedPeerDirectory.GrantedPeer p : peers) {
            if (p == null) {
                throw malformed("meshPeers entry null");
            }
            if (!blank(p.envId()) && !validIdentifier(p.envId())) {
                throw malformed("meshPeers envId malformed");
            }
            requireNoControlChars("meshPeers.name", p.name());
            requireNoControlChars("meshPeers.nodePublic", p.nodePublic());
            for (String scope : p.scopes()) {
                if (scope == null || (!"*".equals(scope) && !SCOPE.matcher(scope).matches())) {
                    throw malformed("meshPeers scope malformed");
                }
            }
        }
    }

    private static void requireCrossEnvInbound(List<CrossEnvInboundGrant> grants) {
        if (grants == null) {
            return;
        }
        for (CrossEnvInboundGrant g : grants) {
            if (g == null) {
                throw malformed("crossEnvInbound entry null");
            }
            String caller = g.callerEnvId();
            if (blank(caller)
                    || (!CrossEnvInboundGrant.WILDCARD_CALLER.equals(caller.trim())
                            && !validIdentifier(caller))) {
                throw malformed("crossEnvInbound callerEnvId malformed");
            }
            for (String scope : g.scopes()) {
                if (scope == null
                        || (!CrossEnvInboundGrant.WILDCARD_SCOPE.equals(scope)
                                && !SCOPE.matcher(scope).matches())) {
                    throw malformed("crossEnvInbound scope malformed");
                }
            }
        }
    }

    private static void requireRules(List<NetworkRuleStore.Rule> inbound,
                                     List<NetworkRuleStore.OutboundRule> outbound) {
        for (NetworkRuleStore.Rule r : inbound) {
            if (r == null || !validIdentifier(r.sourceEnvId()) || !validPort(r.port())) {
                throw malformed("networkRules entry malformed");
            }
        }
        for (NetworkRuleStore.OutboundRule r : outbound) {
            if (r == null || !validIdentifier(r.targetEnvId()) || !validPort(r.port())) {
                throw malformed("outboundNetworkRules entry malformed");
            }
        }
    }

    private static void requirePemOrBlank(String field, String pem) {
        if (blank(pem)) {
            return;
        }
        if (!pem.contains("-----BEGIN CERTIFICATE-----") || !pem.contains("-----END CERTIFICATE-----")) {
            throw malformed(field + " is not a PEM certificate");
        }
        for (int i = 0; i < pem.length(); i++) {
            char c = pem.charAt(i);
            if (c < 0x20 && c != '\n' && c != '\r' && c != '\t') {
                throw malformed(field + " contains control characters");
            }
        }
    }

    private static void requireNoControlChars(String field, String value) {
        if (value == null) {
            return;
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < 0x20 || c == 0x7F) {
                throw malformed(field + " contains control characters");
            }
        }
    }

    private static boolean validPort(int port) {
        return port >= 1 && port <= 65_535;
    }

    private static boolean blank(String s) {
        return s == null || s.isBlank();
    }

    private static NetHandshakeException malformed(String detail) {
        return new NetHandshakeException(200, ERROR_MALFORMED,
                "net handshake: refused — " + detail, null);
    }
}
