package com.studioquack.common.security.envelope;

/**
 * Seals and opens one directional channel payload.
 */
public interface IChannelCipher {

    /** Stable algorithm name carried with the ciphertext. */
    String algorithm();

    byte[] seal(byte[] plaintext, byte[] associatedData);

    byte[] open(byte[] wire, byte[] associatedData);
}
