package com.studioquack.sqs.channel.net;

import java.util.List;
import java.util.Optional;

/**
 * Parsed {@code sq-net status --json} view the daemon consumes. Field names match the open-source Tailscale
 * client JSON ({@code Self}, {@code Peer}, {@code BackendState}).
 */
public record NetAgentStatus(
        String backendState,
        String hostname,
        String publicKey,
        List<String> selfIps,
        String interfaceName,
        List<Peer> peers) {

    public NetAgentStatus {
        selfIps = selfIps == null ? List.of() : List.copyOf(selfIps);
        peers = peers == null ? List.of() : List.copyOf(peers);
    }

    /**
     * True when the agent reports {@code BackendState=Running}.
     */
    public boolean running() {
        return "Running".equalsIgnoreCase(backendState);
    }

    /**
     * True when the agent reports an all-zero placeholder node key before first login.
     */
    public static boolean isZeroNodeKey(String key) {
        if (key == null) {
            return false;
        }
        String trimmed = key.trim();
        if (!trimmed.startsWith("nodekey:") || trimmed.length() <= "nodekey:".length()) {
            return false;
        }
        for (int i = "nodekey:".length(); i < trimmed.length(); i++) {
            if (trimmed.charAt(i) != '0') {
                return false;
            }
        }
        return true;
    }

    /**
     * First IPv4, else the first advertised address (listeners never bind {@code 0.0.0.0}).
     */
    public Optional<String> primaryIp() {
        if (selfIps == null || selfIps.isEmpty()) {
            return Optional.empty();
        }
        for (String ip : selfIps) {
            if (ip != null && ip.indexOf(':') < 0) {
                return Optional.of(ip);
            }
        }
        return Optional.ofNullable(selfIps.getFirst());
    }

    /**
     * Peer for {@code env-<envId>} when no node key is known yet.
     */
    public Optional<Peer> peerByEnvId(String envId) {
        return peerByEnvId(envId, null);
    }

    /**
     * Peer for {@code envId}. A non-blank {@code expectedNodePublic} matches that key only.
     * When the key is unknown, hostname {@code env-<envId>} matches only if it is unique among
     * peers; the online peer is preferred when that hostname occurs once.
     */
    public Optional<Peer> peerByEnvId(String envId, String expectedNodePublic) {
        if (envId == null || envId.isBlank() || peers == null) {
            return Optional.empty();
        }
        if (expectedNodePublic != null && !expectedNodePublic.isBlank()) {
            String wantKey = expectedNodePublic.trim();
            Peer offline = null;
            for (Peer p : peers) {
                if (p == null || p.publicKey() == null || !wantKey.equals(p.publicKey())) {
                    continue;
                }
                if (p.online()) {
                    return Optional.of(p);
                }
                if (offline == null) {
                    offline = p;
                }
            }
            return Optional.ofNullable(offline);
        }
        String want = PeerAddressResolver.hostnameFor(envId);
        Peer match = null;
        int count = 0;
        for (Peer p : peers) {
            if (p != null && want.equals(p.hostname())) {
                count++;
                if (match == null || (p.online() && !match.online())) {
                    match = p;
                }
            }
        }
        if (count != 1) {
            return Optional.empty();
        }
        return Optional.ofNullable(match);
    }

    public record Peer(String hostname, List<String> ips, boolean online, String publicKey) {
        public Peer {
            ips = ips == null ? List.of() : List.copyOf(ips);
            if (publicKey != null && publicKey.isBlank()) {
                publicKey = null;
            }
        }

        public Peer(String hostname, List<String> ips, boolean online) {
            this(hostname, ips, online, null);
        }

        public Optional<String> primaryIp() {
            if (ips == null || ips.isEmpty()) {
                return Optional.empty();
            }
            for (String ip : ips) {
                if (ip != null && ip.indexOf(':') < 0) {
                    return Optional.of(ip);
                }
            }
            return Optional.ofNullable(ips.getFirst());
        }
    }
}
