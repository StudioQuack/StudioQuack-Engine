package com.studioquack.sqs.security.hw;

/**
 * One host mechanism that can answer a hardware challenge.
 * Implementations use the JDK and the operating system only.
 */
public interface HardwareAttestationProvider {

    HwTrustLevel trustLevel();

    boolean available();

    /**
     * Signs the challenge transcript. Returns null when this mechanism is not present.
     */
    HwEvidence answerChallenge(HwChallengeContext context);

    record HwChallengeContext(byte[] serverNonce, String envId, byte[] kemIkm,
                              String daemonJarSha512, byte[] osKeystoreSecret) {
    }

    record HwEvidence(HwTrustLevel trustLevel, String akPubSha384, byte[] quote, byte[] proof) {
    }
}
