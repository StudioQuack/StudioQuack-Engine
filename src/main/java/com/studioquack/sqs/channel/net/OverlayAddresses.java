package com.studioquack.sqs.channel.net;

import java.net.InetAddress;
import java.util.regex.Pattern;

/**
 * Bracket-safe formatting and syntactic validation for IPv4, IPv6, and DNS overlay endpoints.
 */
public final class OverlayAddresses {

    private static final Pattern SAFE_DNS_HOST =
            Pattern.compile("^[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?(?:\\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*$");

    private OverlayAddresses() {
    }

    /**
     * Formats {@code host} and {@code port} into an RFC 3986 authority ({@code [ipv6]:port} or {@code host:port}),
     * rejecting control characters, zone IDs ({@code %}), path/query delimiters, or invalid ports.
     */
    public static String formatHostPort(String host, int port) {
        if (port <= 0 || port > 65_535) {
            throw new IllegalArgumentException("Invalid overlay port: " + port);
        }
        String normalized = normalizeVerifiedHost(host);
        if (normalized.indexOf(':') >= 0) {
            return "[" + normalized + "]:" + port;
        }
        return normalized + ":" + port;
    }

    /**
     * Validates an overlay peer or hub address (IPv4 literal, IPv6 literal with or without brackets, or DNS name)
     * without performing network DNS resolution, returning the unbracketed host token.
     */
    public static String normalizeVerifiedHost(String rawHost) {
        if (rawHost == null) {
            throw new IllegalArgumentException("Overlay host must not be null");
        }
        String h = rawHost.trim();
        if (h.isEmpty() || h.length() > 255) {
            throw new IllegalArgumentException("Overlay host must be 1..255 characters");
        }
        if (h.startsWith("[") && h.endsWith("]") && h.length() > 2) {
            h = h.substring(1, h.length() - 1);
        }
        if (h.startsWith("-") || h.indexOf('%') >= 0 || h.indexOf('/') >= 0
                || h.indexOf('?') >= 0 || h.indexOf('#') >= 0 || h.indexOf('@') >= 0) {
            throw new IllegalArgumentException("Invalid overlay host syntax: " + rawHost);
        }
        for (int i = 0; i < h.length(); i++) {
            char c = h.charAt(i);
            if (c <= 0x20 || c >= 0x7f) {
                throw new IllegalArgumentException("Invalid character in overlay host");
            }
        }
        if (h.indexOf(':') >= 0) {
            // Pure syntactic IPv6 check (no DNS lookup).
            InetAddress.ofLiteral(h);
            return h;
        }
        try {
            InetAddress.ofLiteral(h);
            return h;
        } catch (IllegalArgumentException notIpLiteral) {
            if (!SAFE_DNS_HOST.matcher(h).matches()) {
                throw new IllegalArgumentException("Invalid overlay hostname: " + rawHost);
            }
            return h;
        }
    }

    /**
     * True if {@code rawHost} passes {@link #normalizeVerifiedHost(String)}.
     */
    public static boolean isValidOverlayHost(String rawHost) {
        try {
            normalizeVerifiedHost(rawHost);
            return true;
        } catch (IllegalArgumentException ex) {
            return false;
        }
    }
}
