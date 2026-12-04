package com.studioquack.sqs.channel.wg;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LinuxOverlayFirewallTest {

    @AfterEach
    void reset() {
        LinuxOverlayFirewall.resetForTests();
    }

    @Test
    void initialPlanAllowsListenersAndDropsOtherTcpUdp() {
        List<List<String>> plan = LinuxOverlayFirewall.plan(
                "iptables", "sqnet0", List.of(8443, 9876, 15432), false);
        assertTrue(has(plan, "iptables", "-N", LinuxOverlayFirewall.CHAIN));
        assertTrue(has(plan, "iptables", "-I", "INPUT", "1", "-i", "sqnet0", "-j", LinuxOverlayFirewall.CHAIN));
        assertTrue(joined(plan).contains("-m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT"));
        assertTrue(joined(plan).contains("-p icmp -m icmp --icmp-type destination-unreachable -j ACCEPT"));
        assertTrue(joined(plan).contains("--dport 9876 -j ACCEPT"));
        assertTrue(joined(plan).contains("--dport 8443 -j ACCEPT"));
        assertTrue(joined(plan).contains("--dport 15432 -j ACCEPT"));
        assertTrue(has(plan, "iptables", "-A", LinuxOverlayFirewall.CHAIN, "-p", "tcp", "-j", "DROP"));
        assertTrue(has(plan, "iptables", "-A", LinuxOverlayFirewall.CHAIN, "-p", "udp", "-j", "DROP"));
        assertFalse(joined(plan).contains("-j DROP") && joined(plan).contains("-p icmp")
                && joined(plan).contains("-p icmp -j DROP"));
        int established = indexOf(plan, "ESTABLISHED,RELATED");
        int drop = indexOf(plan, "-p tcp -j DROP");
        assertTrue(established >= 0 && established < drop);
        assertFalse(has(plan, "iptables", "-E", LinuxOverlayFirewall.STAGING, LinuxOverlayFirewall.CHAIN));
    }

    @Test
    void refreshSwapsToStagingBeforeRemovingTheLiveChain() {
        List<List<String>> plan = LinuxOverlayFirewall.plan(
                "ip6tables", "sqnet0", List.of(9876), true);
        String text = joined(plan);
        assertTrue(text.contains("-A " + LinuxOverlayFirewall.STAGING));
        assertTrue(text.contains("--icmpv6-type packet-too-big"));
        assertTrue(text.indexOf("-j " + LinuxOverlayFirewall.STAGING)
                < text.indexOf("-D INPUT -i sqnet0 -j " + LinuxOverlayFirewall.CHAIN));
        assertTrue(text.contains("-E " + LinuxOverlayFirewall.STAGING + " " + LinuxOverlayFirewall.CHAIN));
        assertTrue(text.contains("-p tcp -j DROP"));
        assertTrue(text.contains("-p udp -j DROP"));
    }

    @Test
    void recordsListenerAndRelayPortsWithoutTouchingTheHost() {
        assertFalse(LinuxOverlayFirewall.hostChangesAllowed());
        LinuxOverlayFirewall.ensure("sqnet0", 9876, 8443);
        LinuxOverlayFirewall.syncRelayPorts(Set.of(15432, 0, 70000));
        assertEquals(List.of(8443, 9876, 15432), LinuxOverlayFirewall.allowedTcpPorts());
        LinuxOverlayFirewall.ensureInboundAllow(22022, "sqnet0");
        assertEquals(List.of(8443, 9876, 15432, 22022), LinuxOverlayFirewall.allowedTcpPorts());
        assertFalse(LinuxOverlayFirewall.remove());
    }

    @Test
    void controlPlaneIpsPinDispatchAndLeavePeerAndRelayOpen() {
        List<List<String>> plan = LinuxOverlayFirewall.plan(
                "iptables", "sqnet0", List.of(8443, 9876, 15432), false,
                List.of("100.64.0.10", "100.64.0.11"), 9876);
        String text = joined(plan);
        assertTrue(text.contains("-s 100.64.0.10/32 -m tcp --dport 9876 -j ACCEPT"));
        assertTrue(text.contains("-s 100.64.0.11/32 -m tcp --dport 9876 -j ACCEPT"));
        assertTrue(text.contains("--dport 8443 -j ACCEPT"));
        assertTrue(text.contains("--dport 15432 -j ACCEPT"));
        assertTrue(text.contains("--dport 9876 -j DROP"));
        assertFalse(unscopedDispatchAccept(plan, "9876"));
        assertTrue(text.contains("ESTABLISHED,RELATED"));

        List<List<String>> v6 = LinuxOverlayFirewall.plan(
                "ip6tables", "sqnet0", List.of(8443, 9876), false,
                List.of("100.64.0.10", "fd7a:115c:a1e0::a"), 9876);
        String v6text = joined(v6);
        assertTrue(v6text.contains("-s fd7a:115c:a1e0::a/128 -m tcp --dport 9876 -j ACCEPT"));
        assertFalse(v6text.contains("100.64.0.10"));
        assertTrue(v6text.contains("--dport 8443 -j ACCEPT"));
        assertFalse(unscopedDispatchAccept(v6, "9876"));
    }

    @Test
    void refusesAnInterfaceNameThatIsNotADeviceToken() {
        assertFalse(LinuxOverlayFirewall.validIface("sqnet0; iptables"));
        assertFalse(LinuxOverlayFirewall.validIface("-i"));
        assertFalse(LinuxOverlayFirewall.validIface(""));
        assertTrue(LinuxOverlayFirewall.validIface("sqnet0"));
        LinuxOverlayFirewall.ensure("sqnet0 && rm", 9876, 8443);
        assertEquals(List.of(), LinuxOverlayFirewall.allowedTcpPorts());
    }

    private static boolean unscopedDispatchAccept(List<List<String>> plan, String port) {
        String needle = "--dport " + port + " -j ACCEPT";
        for (List<String> cmd : plan) {
            String joined = String.join(" ", cmd);
            if (joined.contains(needle) && !joined.contains("-s ")) {
                return true;
            }
        }
        return false;
    }

    private static boolean has(List<List<String>> plan, String... expected) {
        for (List<String> cmd : plan) {
            if (cmd.equals(List.of(expected))) {
                return true;
            }
        }
        return false;
    }

    private static String joined(List<List<String>> plan) {
        StringBuilder b = new StringBuilder();
        for (List<String> cmd : plan) {
            b.append(String.join(" ", cmd)).append('\n');
        }
        return b.toString();
    }

    private static int indexOf(List<List<String>> plan, String fragment) {
        String text = joined(plan);
        return text.indexOf(fragment);
    }
}
