package com.studioquack.common.security.entropy;

import java.security.SecureRandom;

/**
 * JDK {@link SecureRandom} entropy. This source is not hardware-backed.
 */
public final class StandardSecureRandomSource implements IHardwareEntropySource {

    private final SecureRandom random;

    public StandardSecureRandomSource() {
        this(new SecureRandom());
    }

    public StandardSecureRandomSource(SecureRandom random) {
        if (random == null) {
            throw new IllegalArgumentException("random");
        }
        this.random = random;
    }

    @Override
    public byte[] nextBytes(int length) {
        if (length < 0 || length > MAX_BYTES) {
            throw new IllegalArgumentException("entropy length refused");
        }
        byte[] out = new byte[length];
        if (length > 0) {
            random.nextBytes(out);
        }
        return out;
    }

    @Override
    public boolean hardwareBacked() {
        return false;
    }
}
