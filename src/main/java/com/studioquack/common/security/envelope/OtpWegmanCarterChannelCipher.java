package com.studioquack.common.security.envelope;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Arrays;

/**
 * Vernam XOR plus a Wegman-Carter tag over GF(2^128). Algorithm {@code ITC-OTP-WC128-V1}.
 * The cursor must advance before the pad bytes are used. A reused offset is refused.
 * The tag is checked before any plaintext byte is released.
 */
public final class OtpWegmanCarterChannelCipher implements IChannelCipher {

    public static final String ALG = "ITC-OTP-WC128-V1";

    /** Pad bytes consumed beyond the plaintext: 16-byte hash key and 16-byte one-time mask. */
    public static final int MAC_PAD_BYTES = 32;

    private static final byte[] LABEL = ALG.getBytes(StandardCharsets.UTF_8);
    private static final int WIRE_VERSION = 1;

    private final PadReader pad;
    private final OffsetCursor cursor;
    private final ReplayGuard replay;

    public OtpWegmanCarterChannelCipher(PadReader pad, OffsetCursor cursor, ReplayGuard replay) {
        if (pad == null || cursor == null || replay == null) {
            throw new IllegalArgumentException("pad, cursor, and replay guard are required");
        }
        this.pad = pad;
        this.cursor = cursor;
        this.replay = replay;
    }

    @Override
    public String algorithm() {
        return ALG;
    }

    @Override
    public byte[] seal(byte[] plaintext, byte[] associatedData) {
        if (plaintext == null) {
            throw new IllegalArgumentException("plaintext");
        }
        int need = Math.addExact(plaintext.length, MAC_PAD_BYTES);
        long offset = cursor.reserve(need);
        if (offset < 0) {
            throw new IllegalStateException("otp pad exhausted");
        }
        byte[] material = pad.read(offset, need);
        byte[] encKey = null;
        byte[] hashKey = null;
        byte[] mask = null;
        byte[] ciphertext = new byte[plaintext.length];
        byte[] header = null;
        try {
            if (material == null || material.length != need) {
                throw new IllegalStateException("otp pad exhausted");
            }
            encKey = Arrays.copyOfRange(material, 0, plaintext.length);
            hashKey = Arrays.copyOfRange(material, plaintext.length, plaintext.length + 16);
            mask = Arrays.copyOfRange(material, plaintext.length + 16, need);
            for (int i = 0; i < plaintext.length; i++) {
                ciphertext[i] = (byte) (plaintext[i] ^ encKey[i]);
            }
            header = header(offset, associatedData);
            byte[] tag = maskTag(hashKey, mask, header, ciphertext);
            try {
                return wire(offset, ciphertext, tag);
            } finally {
                Arrays.fill(tag, (byte) 0);
            }
        } finally {
            zero(material);
            zero(encKey);
            zero(hashKey);
            zero(mask);
            zero(header);
        }
    }

    @Override
    public byte[] open(byte[] wire, byte[] associatedData) {
        if (wire == null || wire.length < 1 + 8 + 4 + 16) {
            throw new IllegalArgumentException("wire");
        }
        ByteBuffer in = ByteBuffer.wrap(wire).order(ByteOrder.BIG_ENDIAN);
        int version = in.get() & 0xff;
        if (version != WIRE_VERSION) {
            throw new IllegalArgumentException("wire version refused");
        }
        long offset = in.getLong();
        int ctLen = in.getInt();
        if (ctLen < 0 || in.remaining() != ctLen + 16) {
            throw new IllegalArgumentException("wire length refused");
        }
        byte[] ciphertext = new byte[ctLen];
        in.get(ciphertext);
        byte[] presented = new byte[16];
        in.get(presented);
        replay.accept(offset);
        int need = Math.addExact(ctLen, MAC_PAD_BYTES);
        byte[] material = pad.read(offset, need);
        byte[] encKey = null;
        byte[] hashKey = null;
        byte[] mask = null;
        byte[] header = null;
        byte[] expected = null;
        try {
            if (material == null || material.length != need) {
                throw new IllegalStateException("otp pad exhausted");
            }
            encKey = Arrays.copyOfRange(material, 0, ctLen);
            hashKey = Arrays.copyOfRange(material, ctLen, ctLen + 16);
            mask = Arrays.copyOfRange(material, ctLen + 16, need);
            header = header(offset, associatedData);
            expected = maskTag(hashKey, mask, header, ciphertext);
            if (!MessageDigest.isEqual(expected, presented)) {
                throw new SecurityException("otp tag refused");
            }
            byte[] plaintext = new byte[ctLen];
            for (int i = 0; i < ctLen; i++) {
                plaintext[i] = (byte) (ciphertext[i] ^ encKey[i]);
            }
            return plaintext;
        } finally {
            zero(material);
            zero(encKey);
            zero(hashKey);
            zero(mask);
            zero(header);
            zero(expected);
            Arrays.fill(presented, (byte) 0);
        }
    }

    /** Reads pad bytes. A short read is refused by the cipher. */
    @FunctionalInterface
    public interface PadReader {
        byte[] read(long offset, int length);
    }

    /**
     * Reserves {@code length} fresh bytes and returns their start offset.
     * The new cursor is durable before this method returns. Exhaustion fails closed.
     */
    @FunctionalInterface
    public interface OffsetCursor {
        long reserve(int length);
    }

    /** Refuses an offset that was already accepted. */
    @FunctionalInterface
    public interface ReplayGuard {
        void accept(long offset);
    }

    static byte[] header(long offset, byte[] associatedData) {
        byte[] aad = associatedData == null ? new byte[0] : associatedData;
        ByteBuffer buf = ByteBuffer.allocate(LABEL.length + 8 + 4 + aad.length).order(ByteOrder.BIG_ENDIAN);
        buf.put(LABEL);
        buf.putLong(offset);
        buf.putInt(aad.length);
        buf.put(aad);
        return buf.array();
    }

    static byte[] maskTag(byte[] hashKey, byte[] mask, byte[] header, byte[] ciphertext) {
        byte[] length = new byte[16];
        ByteBuffer.wrap(length).order(ByteOrder.BIG_ENDIAN)
                .putLong(header.length)
                .putLong(ciphertext.length);
        byte[] input = new byte[header.length + ciphertext.length + length.length];
        System.arraycopy(header, 0, input, 0, header.length);
        System.arraycopy(ciphertext, 0, input, header.length, ciphertext.length);
        System.arraycopy(length, 0, input, header.length + ciphertext.length, length.length);
        byte[] hashed = PolyHash.hash(hashKey, input);
        try {
            byte[] tag = new byte[16];
            for (int i = 0; i < 16; i++) {
                tag[i] = (byte) (hashed[i] ^ mask[i]);
            }
            return tag;
        } finally {
            Arrays.fill(input, (byte) 0);
            Arrays.fill(length, (byte) 0);
            Arrays.fill(hashed, (byte) 0);
        }
    }

    private static byte[] wire(long offset, byte[] ciphertext, byte[] tag) {
        ByteBuffer out = ByteBuffer.allocate(1 + 8 + 4 + ciphertext.length + tag.length)
                .order(ByteOrder.BIG_ENDIAN);
        out.put((byte) WIRE_VERSION);
        out.putLong(offset);
        out.putInt(ciphertext.length);
        out.put(ciphertext);
        out.put(tag);
        return out.array();
    }

    private static void zero(byte[] buf) {
        if (buf != null) {
            Arrays.fill(buf, (byte) 0);
        }
    }

    /** Checked failure used by callers that prefer {@link GeneralSecurityException}. */
    public static GeneralSecurityException refused(String reason) {
        return new GeneralSecurityException(reason);
    }
}
