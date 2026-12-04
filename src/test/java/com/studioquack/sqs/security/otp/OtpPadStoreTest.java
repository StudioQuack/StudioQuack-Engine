package com.studioquack.sqs.security.otp;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OtpPadStoreTest {

    @TempDir
    Path tempDir;

    @Test
    void reserveAndTake_neverReusesAnOffset() {
        OtpPadStore store = new OtpPadStore(tempDir);
        byte[] pad = new byte[32];
        for (int i = 0; i < pad.length; i++) {
            pad[i] = (byte) (i + 1);
        }
        store.create("pad-a", pad);

        byte[] first = store.reserveAndTake("pad-a", 8);
        byte[] second = store.reserveAndTake("pad-a", 8);

        assertArrayEquals(new byte[] {1, 2, 3, 4, 5, 6, 7, 8}, first);
        assertArrayEquals(new byte[] {9, 10, 11, 12, 13, 14, 15, 16}, second);
        assertEquals(16, store.remaining("pad-a"));
    }

    @Test
    void consumedRange_isOverwrittenWithZeros() throws Exception {
        OtpPadStore store = new OtpPadStore(tempDir);
        byte[] pad = new byte[] {9, 9, 9, 9, 4, 4, 4, 4};
        store.create("pad-z", pad);
        store.reserveAndTake("pad-z", 4);

        byte[] onDisk = Files.readAllBytes(tempDir.resolve("otp-pads").resolve("pad-z.sqpad"));
        assertArrayEquals(new byte[] {0, 0, 0, 0, 4, 4, 4, 4}, onDisk);
    }

    @Test
    void exhaustion_failsClosed_andDoesNotWrap() {
        OtpPadStore store = new OtpPadStore(tempDir);
        store.create("pad-e", new byte[] {1, 2, 3, 4});
        assertEquals(4, store.reserveAndTake("pad-e", 4).length);

        IllegalStateException ex = assertThrows(IllegalStateException.class, () -> store.reserveAndTake("pad-e", 1));
        assertEquals(OtpPadStore.EXHAUSTED, ex.getMessage());
        assertEquals(0, store.remaining("pad-e"));
    }

    @Test
    void receiver_rejectsAReplayedOffset() {
        OtpPadStore store = new OtpPadStore(tempDir);
        store.create("pad-r", new byte[] {1, 2, 3, 4, 5, 6, 7, 8});
        store.consumeReceiver("pad-r", 0, 4);

        IllegalStateException ex = assertThrows(IllegalStateException.class,
                () -> store.consumeReceiver("pad-r", 0, 4));
        assertEquals(OtpPadStore.REPLAY, ex.getMessage());
        assertTrue(store.remaining("pad-r") == 8);
    }
}
