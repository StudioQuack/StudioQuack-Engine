package com.studioquack.common.security.envelope;

/**
 * Produces and checks a channel authenticator for one message.
 */
public interface IChannelAuthenticator {

    /** Stable algorithm name. */
    String algorithm();

    String authenticate(byte[] message);

    boolean verify(byte[] message, String token);
}
