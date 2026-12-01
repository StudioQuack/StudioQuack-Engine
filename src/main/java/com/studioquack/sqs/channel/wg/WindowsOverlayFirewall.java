package com.studioquack.sqs.channel.wg;

import com.studioquack.sqs.sandbox.runtime.CliRunner;
import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

/**
 * Ensures Windows Firewall allows control-plane/peer → daemon overlay traffic on the mesh CGNAT
 * range ({@code 100.64.0.0/10} → TCP {@code :9876}/{@code :8443}) using distinct per-port rule
 * names so starting one listener never removes the other's firewall rule.
 */
@Slf4j
public final class WindowsOverlayFirewall {

    /** CGNAT overlay range the mesh agent assigns. */
    public static final String DEFAULT_OVERLAY_REMOTE = "100.64.0.0/10";

    /** Legacy shared rule name from pre-hardening builds — cleaned during {@link #removeInboundAllow()}. */
    static final String LEGACY_RULE_NAME = "StudioQuack mesh overlay listeners";

    private static final Duration NETSH_TIMEOUT = Duration.ofSeconds(15);
    private static final Pattern SAFE_REMOTE_CIDR = Pattern.compile("^[0-9a-fA-F:./,]+$");
    private static final List<Integer> DEFAULT_OVERLAY_PORTS = List.of(9876, 8443);
    private static final Set<Integer> ACTIVE_PORTS = ConcurrentHashMap.newKeySet();

    private WindowsOverlayFirewall() {
    }

    static String ruleNameForPort(int localPort) {
        return "StudioQuack mesh overlay listener (" + localPort + ")";
    }

    public static void ensureInboundAllow(int localPort) {
        ensureInboundAllow(localPort, DEFAULT_OVERLAY_REMOTE);
    }

    public static void ensureInboundAllow(int localPort, String remoteCidr) {
        if (localPort <= 0 || localPort > 65535) {
            return;
        }
        String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        if (!os.contains("win")) {
            return;
        }
        String remote = (remoteCidr == null || remoteCidr.isBlank())
                ? DEFAULT_OVERLAY_REMOTE : remoteCidr.trim();
        if (!SAFE_REMOTE_CIDR.matcher(remote).matches()) {
            log.warn("channel/overlay: refusing unsafe remote CIDR '{}' for Windows firewall rule", remote);
            return;
        }
        ACTIVE_PORTS.add(localPort);
        String ruleName = ruleNameForPort(localPort);
        try {
            // Delete-then-add for THIS port only so sibling listener ports stay intact.
            runNetsh("advfirewall", "firewall", "delete", "rule", "name=" + ruleName);
            int code = runNetsh(
                    "advfirewall", "firewall", "add", "rule",
                    "name=" + ruleName,
                    "dir=in",
                    "action=allow",
                    "protocol=TCP",
                    "localport=" + localPort,
                    "remoteip=" + remote,
                    "profile=any",
                    "enable=yes",
                    "description=StudioQuack control plane/peer to daemon over the private mesh");
            if (code == 0) {
                log.info("channel/overlay: Windows firewall allow ok (TCP {} from {})", localPort, remote);
            } else {
                log.warn("channel/overlay: Windows firewall allow failed (exit {}); "
                                + "overlay commands may fall back to heartbeat until an elevated rule exists "
                                + "for TCP {} from {}",
                        code, localPort, remote);
            }
        } catch (Exception ex) {
            log.warn("channel/overlay: Windows firewall ensure failed ({}); "
                            + "overlay commands may fall back to heartbeat",
                    ex.toString());
        }
    }

    /**
     * Best-effort: drops per-port inbound overlay allow rules plus the legacy shared rule name.
     *
     * @return {@code true} when this host is Windows and {@code netsh} was invoked
     */
    public static boolean removeInboundAllow() {
        String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        if (!os.contains("win")) {
            return false;
        }
        for (String ruleName : ruleNamesToRemove()) {
            try {
                int code = runNetsh("advfirewall", "firewall", "delete", "rule", "name=" + ruleName);
                if (code == 0) {
                    log.info("channel/overlay: Windows firewall rule removed ({})", ruleName);
                } else {
                    log.debug("channel/overlay: Windows firewall delete exited {} for rule '{}'", code, ruleName);
                }
            } catch (Exception ex) {
                log.warn("channel/overlay: Windows firewall delete failed for '{}' ({})",
                        ruleName, ex.toString());
            }
        }
        return true;
    }

    static List<String> ruleNamesToRemove() {
        Set<String> names = new LinkedHashSet<>();
        for (int port : DEFAULT_OVERLAY_PORTS) {
            names.add(ruleNameForPort(port));
        }
        for (int port : ACTIVE_PORTS) {
            names.add(ruleNameForPort(port));
        }
        names.add(LEGACY_RULE_NAME);
        return List.copyOf(names);
    }

    private static int runNetsh(String... args) {
        List<String> argv = new ArrayList<>(args.length + 1);
        argv.add("netsh.exe");
        Collections.addAll(argv, args);
        CliRunner.Result r = CliRunner.run(argv, NETSH_TIMEOUT);
        return r.exitCode();
    }
}
