package com.studioquack.sqs.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Optional comma-separated host lists. An empty list permits every host that already passes
 * the dial or image check. A configured list refuses every other host.
 */
@Component
public class HostAllowlists {

    private static final AtomicReference<Set<String>> AI_HOSTS = new AtomicReference<>(Set.of());
    private static final AtomicReference<Set<String>> REGISTRIES = new AtomicReference<>(Set.of());

    public HostAllowlists(
            @Value("${sqs.ai.allowed-hosts:}") String aiHosts,
            @Value("${sqs.sandbox.allowed-registries:}") String registries) {
        AI_HOSTS.set(parse(aiHosts));
        REGISTRIES.set(parse(registries));
    }

    /** {@code true} when {@code host} may be dialed. */
    public static boolean permitsAiHost(String host) {
        return permits(AI_HOSTS.get(), host);
    }

    /** {@code true} when {@code registry} may be pulled. */
    public static boolean permitsRegistry(String registry) {
        return permits(REGISTRIES.get(), registry);
    }

    /** Replaces both lists. Tests reset with {@link #clearForTests()}. */
    public static void setForTests(String aiHosts, String registries) {
        AI_HOSTS.set(parse(aiHosts));
        REGISTRIES.set(parse(registries));
    }

    public static void clearForTests() {
        AI_HOSTS.set(Set.of());
        REGISTRIES.set(Set.of());
    }

    private static boolean permits(Set<String> allowed, String host) {
        if (allowed == null || allowed.isEmpty()) {
            return true;
        }
        String normalized = normalize(host);
        return !normalized.isEmpty() && allowed.contains(normalized);
    }

    static Set<String> parse(String raw) {
        if (raw == null || raw.isBlank()) {
            return Set.of();
        }
        Set<String> out = new LinkedHashSet<>();
        for (String part : raw.split(",")) {
            String host = normalize(part);
            if (!host.isEmpty()) {
                out.add(host);
            }
        }
        return Set.copyOf(out);
    }

    static String normalize(String host) {
        if (host == null) {
            return "";
        }
        String value = host.trim().toLowerCase(Locale.ROOT);
        if (value.startsWith("[") && value.endsWith("]") && value.length() > 2) {
            value = value.substring(1, value.length() - 1);
        }
        while (value.endsWith(".")) {
            value = value.substring(0, value.length() - 1);
        }
        return value;
    }
}
