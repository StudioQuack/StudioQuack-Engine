package com.studioquack.sqs.channel.wg;

import com.studioquack.sqs.sandbox.runtime.CliRunner;
import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

/**
 * Inbound filter on the overlay interface. Allows established flows, ICMP diagnostics, and the
 * daemon's TCP listeners. Drops new TCP and UDP to every other host port. A missing
 * {@code iptables} binary or a missing privilege is logged and does not stop the daemon.
 */
@Slf4j
public final class LinuxOverlayFirewall {

    public static final String CHAIN = "SQS_OVL_IN";
    static final String STAGING = "SQS_OVL_NEW";
    public static final String DEFAULT_IFACE = "sqnet0";

    private static final Duration TIMEOUT = Duration.ofSeconds(8);
    private static final int DELETE_ATTEMPTS = 8;
    private static final Pattern IFACE = Pattern.compile("^[A-Za-z][A-Za-z0-9_.:-]{0,14}$");
    private static final List<String> ICMP4 = List.of(
            "echo-request", "echo-reply", "destination-unreachable", "time-exceeded", "parameter-problem");
    private static final List<String> ICMP6 = List.of(
            "echo-request", "echo-reply", "packet-too-big", "destination-unreachable",
            "time-exceeded", "parameter-problem");

    private static final Object LOCK = new Object();
    private static final Set<Integer> LISTENER_PORTS = ConcurrentHashMap.newKeySet();
    private static final Set<Integer> RELAY_PORTS = ConcurrentHashMap.newKeySet();
    private static final Set<String> LOGGED = ConcurrentHashMap.newKeySet();
    private static final TreeSet<String> CONTROL_PLANE_IPS = new TreeSet<>();
    private static volatile String activeIface;
    private static volatile boolean installed;
    private static volatile boolean controlPlanePin;
    private static volatile int pinnedDaemonPort = 9876;

    private LinuxOverlayFirewall() {
    }

    /**
     * Installs the filter for the dispatch and peer listeners on {@code iface}.
     */
    public static void ensure(String iface, int daemonApiPort, int peerPort) {
        synchronized (LOCK) {
            if (!rememberIface(iface)) {
                return;
            }
            addPort(LISTENER_PORTS, daemonApiPort);
            addPort(LISTENER_PORTS, peerPort);
            applyLocked();
        }
    }

    /**
     * Pins the dispatch port to {@code controlPlaneIps} and leaves the peer port open.
     */
    public static void ensureWithControlPlaneIps(String iface, int daemonApiPort, int peerPort,
                                                  Collection<String> controlPlaneIps) {
        synchronized (LOCK) {
            if (!rememberIface(iface)) {
                return;
            }
            addPort(LISTENER_PORTS, daemonApiPort);
            addPort(LISTENER_PORTS, peerPort);
            replaceControlPlaneLocked(controlPlaneIps, daemonApiPort);
            controlPlanePin = true;
            applyLocked();
        }
    }

    /**
     * Replaces the dispatch-port source list. A null collection clears the pin.
     */
    public static void syncControlPlaneIps(Collection<String> controlPlaneIps) {
        synchronized (LOCK) {
            if (controlPlaneIps == null) {
                CONTROL_PLANE_IPS.clear();
                controlPlanePin = false;
            } else {
                replaceControlPlaneLocked(controlPlaneIps, pinnedDaemonPort);
                controlPlanePin = true;
            }
            if (installed || !LISTENER_PORTS.isEmpty()) {
                applyLocked();
            }
        }
    }

    public static void ensureInboundAllow(int localPort) {
        ensureInboundAllow(localPort, null);
    }

    public static void ensureInboundAllow(int localPort, String iface) {
        synchronized (LOCK) {
            if (iface != null && !iface.isBlank() && !rememberIface(iface)) {
                return;
            }
            if (!addPort(LISTENER_PORTS, localPort)) {
                return;
            }
            applyLocked();
        }
    }

    /**
     * Replaces the published reverse-port set. Refreshes a filter that is already installed.
     */
    public static void syncRelayPorts(Collection<Integer> ports) {
        synchronized (LOCK) {
            RELAY_PORTS.clear();
            if (ports != null) {
                for (int port : ports) {
                    addPort(RELAY_PORTS, port);
                }
            }
            if (installed) {
                applyLocked();
            }
        }
    }

    /**
     * Removes the chain and its INPUT jump. Returns {@code true} when this host attempted it.
     */
    public static boolean remove() {
        synchronized (LOCK) {
            if (!hostChangesAllowed()) {
                installed = false;
                return false;
            }
            String iface = ifaceOrDefault();
            boolean attempted = false;
            for (String tool : List.of("iptables", "ip6tables")) {
                if (!commandPresent(tool)) {
                    continue;
                }
                attempted = true;
                deleteJumps(tool, iface, CHAIN);
                deleteJumps(tool, iface, STAGING);
                destroyChain(tool, CHAIN);
                destroyChain(tool, STAGING);
            }
            installed = false;
            if (attempted) {
                log.info("channel/overlay: inbound filter removed");
            }
            return attempted;
        }
    }

    static boolean validIface(String iface) {
        return iface != null && IFACE.matcher(iface).matches();
    }

    static List<Integer> allowedTcpPorts() {
        synchronized (LOCK) {
            return List.copyOf(mergedPorts());
        }
    }

    static void resetForTests() {
        synchronized (LOCK) {
            LISTENER_PORTS.clear();
            RELAY_PORTS.clear();
            LOGGED.clear();
            CONTROL_PLANE_IPS.clear();
            activeIface = null;
            installed = false;
            controlPlanePin = false;
            pinnedDaemonPort = 9876;
        }
    }

    /**
     * Command list for a first install ({@code replacing == false}) or a swap onto a staging
     * chain that is renamed back to {@link #CHAIN}.
     */
    static List<List<String>> plan(String tool, String iface, List<Integer> ports, boolean replacing) {
        return plan(tool, iface, ports, replacing, null, -1);
    }

    static List<List<String>> plan(String tool, String iface, List<Integer> ports, boolean replacing,
                                    Collection<String> controlPlaneIps, int daemonApiPort) {
        String next = replacing ? STAGING : CHAIN;
        List<List<String>> out = new ArrayList<>();
        out.add(List.of(tool, "-N", next));
        out.add(List.of(tool, "-F", next));
        out.addAll(ruleCommands(tool, next, ports, controlPlaneIps, daemonApiPort));
        out.add(List.of(tool, "-I", "INPUT", "1", "-i", iface, "-j", next));
        if (replacing) {
            out.add(List.of(tool, "-D", "INPUT", "-i", iface, "-j", CHAIN));
            out.add(List.of(tool, "-F", CHAIN));
            out.add(List.of(tool, "-X", CHAIN));
            out.add(List.of(tool, "-E", STAGING, CHAIN));
        }
        return List.copyOf(out);
    }

    static List<List<String>> ruleCommands(String tool, String chain, List<Integer> ports) {
        return ruleCommands(tool, chain, ports, null, -1);
    }

    static List<List<String>> ruleCommands(String tool, String chain, List<Integer> ports,
                                            Collection<String> controlPlaneIps, int daemonApiPort) {
        List<List<String>> out = new ArrayList<>();
        out.add(List.of(tool, "-A", chain, "-m", "conntrack", "--ctstate", "ESTABLISHED,RELATED", "-j", "ACCEPT"));
        if ("ip6tables".equals(tool)) {
            for (String type : ICMP6) {
                out.add(List.of(tool, "-A", chain, "-p", "ipv6-icmp", "-m", "icmp6",
                        "--icmpv6-type", type, "-j", "ACCEPT"));
            }
        } else {
            for (String type : ICMP4) {
                out.add(List.of(tool, "-A", chain, "-p", "icmp", "-m", "icmp",
                        "--icmp-type", type, "-j", "ACCEPT"));
            }
        }
        boolean pin = controlPlaneIps != null && daemonApiPort >= 1 && daemonApiPort <= 65535;
        List<String> sources = pin ? sourcesFor(tool, controlPlaneIps) : List.of();
        String prefix = "ip6tables".equals(tool) ? "/128" : "/32";
        if (ports != null) {
            for (int port : ports) {
                if (port < 1 || port > 65535) {
                    continue;
                }
                if (pin && port == daemonApiPort) {
                    for (String ip : sources) {
                        out.add(List.of(tool, "-A", chain, "-p", "tcp", "-s", ip + prefix, "-m", "tcp",
                                "--dport", Integer.toString(port), "-j", "ACCEPT"));
                    }
                    out.add(List.of(tool, "-A", chain, "-p", "tcp", "-m", "tcp",
                            "--dport", Integer.toString(port), "-j", "DROP"));
                } else {
                    out.add(List.of(tool, "-A", chain, "-p", "tcp", "-m", "tcp",
                            "--dport", Integer.toString(port), "-j", "ACCEPT"));
                }
            }
        }
        out.add(List.of(tool, "-A", chain, "-p", "tcp", "-j", "DROP"));
        out.add(List.of(tool, "-A", chain, "-p", "udp", "-j", "DROP"));
        return List.copyOf(out);
    }

    private static void applyLocked() {
        if (!hostChangesAllowed()) {
            return;
        }
        String iface = ifaceOrDefault();
        if (!validIface(iface)) {
            warnOnce("iface", "channel/overlay: inbound filter refused (interface name)");
            return;
        }
        List<Integer> ports = List.copyOf(mergedPorts());
        Collection<String> controlIps = controlPlanePin ? List.copyOf(CONTROL_PLANE_IPS) : null;
        int daemonPort = controlPlanePin ? pinnedDaemonPort : -1;
        boolean v4 = false;
        boolean v6 = false;
        if (commandPresent("iptables")) {
            v4 = applyTool("iptables", iface, ports, controlIps, daemonPort);
        } else {
            warnOnce("iptables-missing", "channel/overlay: iptables absent — inbound filter not installed");
        }
        if (commandPresent("ip6tables")) {
            v6 = applyTool("ip6tables", iface, ports, controlIps, daemonPort);
        } else {
            warnOnce("ip6tables-missing", "channel/overlay: ip6tables absent — ipv6 inbound filter not installed");
        }
        installed = v4 || v6;
        if (installed && LOGGED.add("installed")) {
            log.info("channel/overlay: inbound filter on {} tcp {}", iface, ports);
        } else if (installed) {
            log.debug("channel/overlay: inbound filter refreshed on {} tcp {}", iface, ports);
        }
    }

    private static boolean applyTool(String tool, String iface, List<Integer> ports,
                                      Collection<String> controlPlaneIps, int daemonApiPort) {
        boolean liveCanonical = jumpPresent(tool, iface, CHAIN);
        boolean liveStaging = jumpPresent(tool, iface, STAGING);
        String live = liveCanonical ? CHAIN : liveStaging ? STAGING : null;
        String next = CHAIN.equals(live) ? STAGING : CHAIN;
        if (!buildChain(tool, next, ports, controlPlaneIps, daemonApiPort)) {
            destroyChain(tool, next);
            warnOnce(tool + "-build", "channel/overlay: " + tool + " inbound filter not installed");
            return false;
        }
        CliRunner.Result hooked = run(List.of(tool, "-I", "INPUT", "1", "-i", iface, "-j", next));
        if (!hooked.ok()) {
            destroyChain(tool, next);
            warnOnce(tool + "-hook", "channel/overlay: " + tool + " inbound filter not hooked ("
                    + brief(hooked) + ")");
            return false;
        }
        if (live != null) {
            deleteJumps(tool, iface, live);
            destroyChain(tool, live);
        }
        if (!CHAIN.equals(next)) {
            CliRunner.Result renamed = run(List.of(tool, "-E", next, CHAIN));
            if (!renamed.ok()) {
                warnOnce(tool + "-rename", "channel/overlay: " + tool
                        + " inbound filter left on " + next + " (" + brief(renamed) + ")");
            }
        }
        return true;
    }

    private static boolean buildChain(String tool, String chain, List<Integer> ports,
                                       Collection<String> controlPlaneIps, int daemonApiPort) {
        CliRunner.Result created = run(List.of(tool, "-N", chain));
        if (!created.ok() && !text(created).contains("already exists")) {
            return false;
        }
        if (!run(List.of(tool, "-F", chain)).ok()) {
            return false;
        }
        for (List<String> cmd : ruleCommands(tool, chain, ports, controlPlaneIps, daemonApiPort)) {
            if (!run(cmd).ok()) {
                return false;
            }
        }
        return true;
    }

    private static boolean jumpPresent(String tool, String iface, String chain) {
        return run(List.of(tool, "-C", "INPUT", "-i", iface, "-j", chain)).ok();
    }

    private static void deleteJumps(String tool, String iface, String chain) {
        List<String> cmd = List.of(tool, "-D", "INPUT", "-i", iface, "-j", chain);
        for (int i = 0; i < DELETE_ATTEMPTS; i++) {
            if (!run(cmd).ok()) {
                return;
            }
        }
    }

    private static void destroyChain(String tool, String chain) {
        run(List.of(tool, "-F", chain));
        run(List.of(tool, "-X", chain));
    }

    private static void replaceControlPlaneLocked(Collection<String> controlPlaneIps, int daemonPort) {
        CONTROL_PLANE_IPS.clear();
        if (controlPlaneIps != null) {
            for (String raw : controlPlaneIps) {
                String ip = normalizeControlPlaneIp(raw);
                if (ip != null) {
                    CONTROL_PLANE_IPS.add(ip);
                }
            }
        }
        if (daemonPort >= 1 && daemonPort <= 65535) {
            pinnedDaemonPort = daemonPort;
        }
    }

    static String normalizeControlPlaneIp(String raw) {
        if (raw == null) {
            return null;
        }
        String ip = raw.trim();
        if (ip.isEmpty() || ip.indexOf('/') >= 0 || ip.indexOf('*') >= 0 || ip.indexOf(' ') >= 0) {
            return null;
        }
        if ("0.0.0.0".equals(ip) || "::".equals(ip)) {
            return null;
        }
        boolean v6 = ip.indexOf(':') >= 0;
        if (v6) {
            for (int i = 0; i < ip.length(); i++) {
                char c = ip.charAt(i);
                boolean hex = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') || c == ':';
                if (!hex) {
                    return null;
                }
            }
            return ip.toLowerCase(Locale.ROOT);
        }
        String[] parts = ip.split("\\.", -1);
        if (parts.length != 4) {
            return null;
        }
        for (String part : parts) {
            if (part.isEmpty() || (part.length() > 1 && part.charAt(0) == '0')) {
                return null;
            }
            try {
                int n = Integer.parseInt(part);
                if (n < 0 || n > 255) {
                    return null;
                }
            } catch (NumberFormatException ex) {
                return null;
            }
        }
        return ip;
    }

    private static List<String> sourcesFor(String tool, Collection<String> controlPlaneIps) {
        boolean v6tool = "ip6tables".equals(tool);
        List<String> out = new ArrayList<>();
        for (String raw : controlPlaneIps) {
            String ip = normalizeControlPlaneIp(raw);
            if (ip == null) {
                continue;
            }
            boolean v6 = ip.indexOf(':') >= 0;
            if (v6 == v6tool) {
                out.add(ip);
            }
        }
        return List.copyOf(out);
    }

    private static boolean rememberIface(String iface) {
        if (iface == null || iface.isBlank()) {
            return true;
        }
        String name = iface.trim();
        if (!validIface(name)) {
            warnOnce("bad-iface", "channel/overlay: refusing interface name for inbound filter");
            return false;
        }
        activeIface = name;
        return true;
    }

    private static boolean addPort(Set<Integer> into, int port) {
        if (port < 1 || port > 65535) {
            return false;
        }
        into.add(port);
        return true;
    }

    private static TreeSet<Integer> mergedPorts() {
        TreeSet<Integer> ports = new TreeSet<>();
        ports.addAll(LISTENER_PORTS);
        ports.addAll(RELAY_PORTS);
        return ports;
    }

    private static String ifaceOrDefault() {
        return activeIface == null || activeIface.isBlank() ? DEFAULT_IFACE : activeIface;
    }

    static boolean hostChangesAllowed() {
        if (!linuxHost()) {
            return false;
        }
        String cmd = System.getProperty("sun.java.command", "").toLowerCase(Locale.ROOT);
        return !cmd.contains("surefire") && !cmd.contains("junit");
    }

    private static boolean linuxHost() {
        String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        return os.contains("nux") || os.contains("nix");
    }

    private static boolean commandPresent(String name) {
        try {
            CliRunner.Result r = CliRunner.run(
                    List.of("sh", "-c", "command -v " + name), Duration.ofSeconds(2));
            return r.ok() && r.stdout() != null && !r.stdout().isBlank();
        } catch (RuntimeException ex) {
            return false;
        }
    }

    private static CliRunner.Result run(List<String> argv) {
        List<String> cmd = argv;
        if (elevate()) {
            cmd = new ArrayList<>(argv.size() + 2);
            cmd.add("sudo");
            cmd.add("-n");
            cmd.addAll(argv);
        }
        try {
            return CliRunner.run(cmd, TIMEOUT);
        } catch (RuntimeException ex) {
            return new CliRunner.Result(-1, "", ex.toString(), false, 0);
        }
    }

    private static volatile Boolean elevate;

    private static boolean elevate() {
        Boolean cached = elevate;
        if (cached != null) {
            return cached;
        }
        boolean needed = true;
        try {
            CliRunner.Result r = CliRunner.run(List.of("id", "-u"), Duration.ofSeconds(2));
            needed = !(r.ok() && r.stdout() != null && "0".equals(r.stdout().trim()));
        } catch (RuntimeException ex) {
            needed = true;
        }
        elevate = needed;
        return needed;
    }

    private static void warnOnce(String key, String message) {
        if (LOGGED.add(key)) {
            log.warn(message);
        }
    }

    private static String text(CliRunner.Result r) {
        String err = r.stderr() == null ? "" : r.stderr();
        String out = r.stdout() == null ? "" : r.stdout();
        return (err + " " + out).toLowerCase(Locale.ROOT);
    }

    private static String brief(CliRunner.Result r) {
        String raw = ((r.stderr() == null ? "" : r.stderr()) + " " + (r.stdout() == null ? "" : r.stdout())).trim();
        raw = raw.replace('\n', ' ');
        if (raw.length() > 160) {
            raw = raw.substring(0, 160);
        }
        return raw.isEmpty() ? "exit " + r.exitCode() : raw;
    }
}
