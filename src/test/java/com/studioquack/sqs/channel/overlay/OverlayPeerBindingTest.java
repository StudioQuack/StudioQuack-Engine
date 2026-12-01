package com.studioquack.sqs.channel.overlay;

import org.junit.jupiter.api.Test;

import java.net.InetAddress;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Overlay address comparison, including IPv6 textual forms. */
class OverlayPeerBindingTest {

    @Test
    void samePeerAddress_acceptsBracketedAndZonedIpv6() throws Exception {
        InetAddress v6 = InetAddress.getByName("fd7a:115c:a1e0::a");
        assertTrue(OverlayPeerListener.samePeerAddress("fd7a:115c:a1e0::a", v6));
        assertTrue(OverlayPeerListener.samePeerAddress("[fd7a:115c:a1e0::a]", v6));
        assertTrue(OverlayPeerListener.samePeerAddress("fd7a:115c:a1e0::a%utun0", v6));
        assertFalse(OverlayPeerListener.samePeerAddress("fd7a:115c:a1e0::b", v6));
        assertTrue(OverlayPeerListener.samePeerAddress("127.0.0.1", InetAddress.getByName("127.0.0.1")));
    }
}
