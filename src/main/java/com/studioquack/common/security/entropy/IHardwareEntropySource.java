package com.studioquack.common.security.entropy;

/**
 * Supplies random bytes for one-time pads and secret sharing.
 * A hardware source refuses to invent bytes when the device cannot be read and a fallback is forbidden.
 */
public interface IHardwareEntropySource {

    /**
     * Returns exactly {@code length} fresh bytes.
     * A negative length, or a length above {@link #MAX_BYTES}, is refused.
     */
    byte[] nextBytes(int length);

    /** {@code true} when the bytes come from a hardware device. */
    boolean hardwareBacked();

    /** Largest single read. A larger request is refused. */
    int MAX_BYTES = 1_048_576;
}
