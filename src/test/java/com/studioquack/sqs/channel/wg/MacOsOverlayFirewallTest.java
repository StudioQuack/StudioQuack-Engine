package com.studioquack.sqs.channel.wg;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MacOsOverlayFirewallTest {

    @Test
    void dispatchPortIsPinnedAndPeerPortStaysOpen() {
        String rules = MacOsOverlayFirewall.rules(
                "utun0", 9876, 8443, List.of(15432), List.of("100.64.0.10", "0.0.0.0/0"));
        assertTrue(rules.contains("from 100.64.0.10 to any port 9876"));
        assertTrue(rules.contains("block in quick on utun0 proto tcp from any to any port 9876"));
        assertTrue(rules.contains("to any port 8443"));
        assertTrue(rules.contains("to any port 15432"));
        assertFalse(rules.contains("0.0.0.0/0"));
        assertFalse(rules.contains("from 100.64.0.10 to any port 8443"));
        assertFalse(MacOsOverlayFirewall.hostChangesAllowed());
        assertFalse(MacOsOverlayFirewall.remove());
    }
}
