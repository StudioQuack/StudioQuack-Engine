package com.studioquack.sqs.channel.wg;

import com.studioquack.sqs.sandbox.runtime.CliRunner;
import lombok.extern.slf4j.Slf4j;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.TreeSet;

/**
 * Packet filter anchor for the overlay interface. A missing privilege leaves the anchor unloaded
 * so the process-level source check remains the enforcement point.
 */
@Slf4j
public final class MacOsOverlayFirewall {

    public static final String ANCHOR = "com.studioquack.overlay";

    private static final Duration TIMEOUT = Duration.ofSeconds(8);

    private MacOsOverlayFirewall() {
    }

    public static void ensureWithControlPlaneIps(String iface, int daemonApiPort, int peerPort,
                                                  Collection<String> controlPlaneIps) {
        if (!hostChangesAllowed()) {
            return;
        }
        String rules = rules(iface, daemonApiPort, peerPort, List.of(), controlPlaneIps);
        if (rules.isBlank()) {
            return;
        }
        Path file = null;
        try {
            file = Files.createTempFile("sq-overlay-", ".pf");
            Files.writeString(file, rules);
            CliRunner.Result result = CliRunner.run(List.of(
                    "pfctl", "-a", ANCHOR, "-f", file.toString()), TIMEOUT);
            if (!result.ok()) {
                log.warn("channel/overlay: packet filter anchor not installed");
            }
        } catch (Exception ex) {
            log.warn("channel/overlay: packet filter anchor not installed");
        } finally {
            if (file != null) {
                try {
                    Files.deleteIfExists(file);
                } catch (Exception ignored) {
                    // The temporary rule file is already unused.
                }
            }
        }
    }

    /**
     * Removes the anchor. Returns false when this process will not change the host filter.
     */
    public static boolean remove() {
        if (!hostChangesAllowed()) {
            return false;
        }
        CliRunner.Result result = CliRunner.run(List.of("pfctl", "-a", ANCHOR, "-F", "all"), TIMEOUT);
        return result.ok();
    }

    /**
     * Dispatch port accepts only the listed hosts. The peer port stays open to granted peers.
     */
    public static String rules(String iface, int daemonApiPort, int peerPort,
                               Collection<Integer> relayPorts, Collection<String> controlPlaneIps) {
        String device = iface == null || iface.isBlank() ? "utun" : iface.trim();
        if (!device.matches("^[A-Za-z][A-Za-z0-9_.:-]{0,14}$")) {
            return "";
        }
        StringBuilder out = new StringBuilder();
        for (String ip : sources(controlPlaneIps)) {
            String family = ip.indexOf(':') >= 0 ? "inet6" : "inet";
            out.append("pass in quick on ").append(device).append(' ').append(family)
                    .append(" proto tcp from ").append(ip)
                    .append(" to any port ").append(daemonApiPort).append('\n');
        }
        if (controlPlaneIps != null) {
            out.append("block in quick on ").append(device)
                    .append(" proto tcp from any to any port ").append(daemonApiPort).append('\n');
        }
        if (peerPort >= 1 && peerPort <= 65535) {
            out.append("pass in quick on ").append(device)
                    .append(" proto tcp from any to any port ").append(peerPort).append('\n');
        }
        if (relayPorts != null) {
            for (int port : relayPorts) {
                if (port >= 1 && port <= 65535 && port != daemonApiPort) {
                    out.append("pass in quick on ").append(device)
                            .append(" proto tcp from any to any port ").append(port).append('\n');
                }
            }
        }
        return out.toString();
    }

    static boolean hostChangesAllowed() {
        String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        if (!os.contains("mac")) {
            return false;
        }
        String cmd = System.getProperty("sun.java.command", "").toLowerCase(Locale.ROOT);
        return !cmd.contains("surefire") && !cmd.contains("junit");
    }

    private static List<String> sources(Collection<String> controlPlaneIps) {
        TreeSet<String> out = new TreeSet<>();
        if (controlPlaneIps == null) {
            return List.of();
        }
        for (String raw : controlPlaneIps) {
            if (raw == null) {
                continue;
            }
            String ip = raw.trim();
            if (ip.isEmpty() || ip.indexOf('/') >= 0 || ip.indexOf('*') >= 0 || ip.indexOf(' ') >= 0) {
                continue;
            }
            if ("0.0.0.0".equals(ip) || "::".equals(ip)) {
                continue;
            }
            out.add(ip.indexOf(':') >= 0 ? ip.toLowerCase(Locale.ROOT) : ip);
        }
        return new ArrayList<>(out);
    }
}
