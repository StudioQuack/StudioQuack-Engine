package com.studioquack.common.security.envelope;

import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EnvelopeCryptoCommandMacTest {

    private static byte[] ikm(byte fill) {
        byte[] b = new byte[32];
        Arrays.fill(b, fill);
        return b;
    }

    @Test
    void roundTrip() {
        byte[] ikm = ikm((byte) 0xA1);
        String mac = EnvelopeCrypto.macCommand(
                ikm, "env-a", "c1", "deploy", "2026-09-04T00:00:00Z", "{\"n\":1}");
        assertTrue(mac.startsWith(EnvelopeCrypto.COMMAND_MAC_ALG + "."));
        assertTrue(EnvelopeCrypto.verifyCommandMac(
                ikm, "env-a", "c1", "deploy", "2026-09-04T00:00:00Z", "{\"n\":1}", mac));
    }

    @Test
    void envBindingRejectsCrossEnvReplay() {
        byte[] ikm = ikm((byte) 0xA1);
        String mac = EnvelopeCrypto.macCommand(
                ikm, "env-a", "c1", "deploy", "2026-09-04T00:00:00Z", "{}");
        assertFalse(EnvelopeCrypto.verifyCommandMac(
                ikm, "env-b", "c1", "deploy", "2026-09-04T00:00:00Z", "{}", mac));
    }

    @Test
    void blankMacIsAMiss() {
        byte[] ikm = ikm((byte) 0xA1);
        assertFalse(EnvelopeCrypto.verifyCommandMac(
                ikm, "env-a", "c1", "deploy", "2026-09-04T00:00:00Z", "{}", null));
        assertFalse(EnvelopeCrypto.verifyCommandMac(
                ikm, "env-a", "c1", "deploy", "2026-09-04T00:00:00Z", "{}", ""));
    }

    @Test
    void v1AndV2CommandMacsBothVerify() {
        byte[] ikm = ikm((byte) 0xA1);
        String[] types = {"deploy", "start-run", "set-warm-target", "set-deps"};
        for (String type : types) {
            String v1 = EnvelopeCrypto.macCommand(ikm, "env-a", "c1", type, "2026-09-04T00:00:00Z", "{}");
            String v2 = EnvelopeCrypto.macCommandV2(ikm, "env-a", "c1", type, "2026-09-04T00:00:00Z", "{}");
            assertTrue(v1.startsWith("sqcmd1."));
            assertTrue(v2.startsWith("sqcmd2."));
            assertTrue(EnvelopeCrypto.verifyCommandMacAny(
                    ikm, "env-a", "c1", type, "2026-09-04T00:00:00Z", "{}", v1));
            assertTrue(EnvelopeCrypto.verifyCommandMacAny(
                    ikm, "env-a", "c1", type, "2026-09-04T00:00:00Z", "{}", v2));
            assertFalse(EnvelopeCrypto.verifyCommandMac(
                    ikm, "env-a", "c1", type, "2026-09-04T00:00:00Z", "{}", v2));
        }
    }
}
