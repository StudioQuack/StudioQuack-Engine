package com.studioquack.sqs.channel.wg;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WindowsOverlayFirewallTest {

    @Test
    void usesDistinctRuleNamesPerOverlayPort_andRemovesPortRulesPlusLegacyRule() {
        String reverseRule = WindowsOverlayFirewall.ruleNameForPort(9876);
        String peerRule = WindowsOverlayFirewall.ruleNameForPort(8443);

        assertEquals("StudioQuack mesh overlay listener (9876)", reverseRule);
        assertEquals("StudioQuack mesh overlay listener (8443)", peerRule);
        assertNotEquals(reverseRule, peerRule);

        List<String> toRemove = WindowsOverlayFirewall.ruleNamesToRemove();
        assertTrue(toRemove.contains(reverseRule));
        assertTrue(toRemove.contains(peerRule));
        assertTrue(toRemove.contains(WindowsOverlayFirewall.LEGACY_RULE_NAME));
    }
}
