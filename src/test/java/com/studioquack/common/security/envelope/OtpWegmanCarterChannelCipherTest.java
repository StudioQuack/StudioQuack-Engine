package com.studioquack.common.security.envelope;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OtpWegmanCarterChannelCipherTest {

    @Test
    void gf128_reduction_and_horner_match_hand_vectors() {
        byte[] x127 = new byte[16];
        x127[0] = (byte) 0x80;
        byte[] x = new byte[16];
        x[15] = 0x02;
        byte[] reduced = PolyHash.multiply(x127, x);
        byte[] expect = new byte[16];
        expect[15] = (byte) 0x87;
        assertArrayEquals(expect, reduced);
        assertArrayEquals(expect, PolyHash.hash(x, x127));

        byte[] one = new byte[16];
        one[15] = 0x01;
        assertArrayEquals(x127, PolyHash.multiply(one, x127));
        assertArrayEquals(new byte[16], PolyHash.hash(x, new byte[0]));
    }

    @Test
    void oneBitTamperAndReplayAndExhaustionFailClosed() {
        byte[] pad = new byte[256];
        for (int i = 0; i < pad.length; i++) {
            pad[i] = (byte) (i * 17 + 3);
        }
        MemoryPad memory = new MemoryPad(pad);
        OtpWegmanCarterChannelCipher cipher = new OtpWegmanCarterChannelCipher(
                memory, memory, memory);
        byte[] plain = "channel-body".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        byte[] aad = "oci-build-stage-file".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        byte[] wire = cipher.seal(plain, aad);
        assertArrayEquals(plain, cipher.open(wire, aad));
        assertThrows(IllegalStateException.class, () -> cipher.open(wire, aad));

        byte[] tampered = wire.clone();
        tampered[tampered.length - 1] ^= 0x01;
        MemoryPad fresh = new MemoryPad(pad);
        OtpWegmanCarterChannelCipher reader = new OtpWegmanCarterChannelCipher(fresh, fresh, fresh);
        assertThrows(SecurityException.class, () -> reader.open(tampered, aad));

        byte[] offsetFlip = wire.clone();
        offsetFlip[1] ^= 0x01;
        assertThrows(RuntimeException.class, () -> new OtpWegmanCarterChannelCipher(
                new MemoryPad(pad), new MemoryPad(pad), new MemoryPad(pad)).open(offsetFlip, aad));

        MemoryPad tiny = new MemoryPad(new byte[plain.length + 31]);
        OtpWegmanCarterChannelCipher exhausted = new OtpWegmanCarterChannelCipher(tiny, tiny, tiny);
        assertThrows(IllegalStateException.class, () -> exhausted.seal(plain, aad));
        assertEquals(0, tiny.next.get());
    }

    @Test
    void authenticatorConsumes32BytesAndRejectsReplay() {
        byte[] pad = new byte[128];
        Arrays.fill(pad, (byte) 9);
        MemoryPad memory = new MemoryPad(pad);
        String token = WegmanCarterOtpAuthenticator.macCommand(
                memory, memory, "env-a", "c1", "deploy", "t", "{}");
        assertTrue(token.startsWith("sqcmd3."));
        assertEquals(32, memory.next.get());
        assertTrue(WegmanCarterOtpAuthenticator.verifyCommand(
                memory, memory, "env-a", "c1", "deploy", "t", "{}", token));
        assertFalse(WegmanCarterOtpAuthenticator.verifyCommand(
                memory, memory, "env-a", "c1", "deploy", "t", "{}", token));

        MemoryPad cred = new MemoryPad(pad);
        String sqikm = WegmanCarterOtpAuthenticator.fromPad(cred, cred, "env-a");
        assertTrue(sqikm.startsWith("sqikm3."));
        assertTrue(WegmanCarterOtpAuthenticator.matchesCredential(cred, cred, "env-a", sqikm));
    }

    private static final class MemoryPad implements OtpWegmanCarterChannelCipher.PadReader,
            OtpWegmanCarterChannelCipher.OffsetCursor, OtpWegmanCarterChannelCipher.ReplayGuard {
        private final byte[] pad;
        private final AtomicLong next = new AtomicLong();
        private final ConcurrentHashMap<Long, Boolean> used = new ConcurrentHashMap<>();

        private MemoryPad(byte[] pad) {
            this.pad = pad;
        }

        @Override
        public byte[] read(long offset, int length) {
            if (offset < 0 || length < 0 || offset + length > pad.length) {
                throw new IllegalStateException("otp pad exhausted");
            }
            return Arrays.copyOfRange(pad, (int) offset, (int) offset + length);
        }

        @Override
        public long reserve(int length) {
            while (true) {
                long start = next.get();
                if (start < 0 || length < 0 || start > pad.length - length) {
                    throw new IllegalStateException("otp pad exhausted");
                }
                if (next.compareAndSet(start, start + length)) {
                    return start;
                }
            }
        }

        @Override
        public void accept(long offset) {
            if (used.putIfAbsent(offset, Boolean.TRUE) != null) {
                throw new IllegalStateException("otp offset already consumed");
            }
        }
    }
}
