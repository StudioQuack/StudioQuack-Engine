package com.studioquack.common.security.envelope;

import java.util.Arrays;

/**
 * Polynomial hash over GF(2^128) with irreducible polynomial x^128 + x^7 + x^2 + x + 1.
 * Byte 0 bit 7 is the coefficient of x^127, and byte 15 bit 0 is the coefficient of x^0.
 */
public final class PolyHash {

    /** Reduction constant for x^128 = x^7 + x^2 + x + 1. */
    public static final int REDUCTION = 0x87;

    private PolyHash() {
    }

    /**
     * Horner evaluation of {@code data} under {@code key}. A short final block is zero-padded.
     * An empty input hashes to 16 zero bytes.
     */
    public static byte[] hash(byte[] key, byte[] data) {
        requireBlock(key, "key");
        byte[] acc = new byte[16];
        if (data == null || data.length == 0) {
            return acc;
        }
        byte[] block = new byte[16];
        try {
            for (int off = 0; off < data.length; off += 16) {
                Arrays.fill(block, (byte) 0);
                int n = Math.min(16, data.length - off);
                System.arraycopy(data, off, block, 0, n);
                xor(acc, block);
                byte[] next = multiply(acc, key);
                System.arraycopy(next, 0, acc, 0, 16);
                Arrays.fill(next, (byte) 0);
            }
            return acc.clone();
        } finally {
            Arrays.fill(block, (byte) 0);
            Arrays.fill(acc, (byte) 0);
        }
    }

    /** Field multiply. Both inputs must be 16 bytes. */
    public static byte[] multiply(byte[] a, byte[] b) {
        requireBlock(a, "a");
        requireBlock(b, "b");
        byte[] z = new byte[16];
        byte[] x = Arrays.copyOf(a, 16);
        try {
            for (int power = 0; power < 128; power++) {
                if (coefficient(b, power) == 1) {
                    xor(z, x);
                }
                if (power != 127) {
                    xtime(x);
                }
            }
            return z.clone();
        } finally {
            Arrays.fill(x, (byte) 0);
            Arrays.fill(z, (byte) 0);
        }
    }

    static void xtime(byte[] element) {
        int carry = 0;
        for (int i = 15; i >= 0; i--) {
            int current = element[i] & 0xff;
            int nextCarry = (current >>> 7) & 1;
            element[i] = (byte) (((current << 1) & 0xff) | carry);
            carry = nextCarry;
        }
        if (carry == 1) {
            element[15] = (byte) (element[15] ^ REDUCTION);
        }
    }

    private static int coefficient(byte[] element, int power) {
        int byteIndex = 15 - (power >>> 3);
        int bit = power & 7;
        return (element[byteIndex] >> bit) & 1;
    }

    private static void xor(byte[] into, byte[] block) {
        for (int i = 0; i < 16; i++) {
            into[i] = (byte) (into[i] ^ block[i]);
        }
    }

    private static void requireBlock(byte[] block, String name) {
        if (block == null || block.length != 16) {
            throw new IllegalArgumentException(name + " must be 16 bytes");
        }
    }
}
