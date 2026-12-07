package com.studioquack.sqs.security.hw;

/**
 * One host mechanism that can answer a hardware challenge.
 * Implementations use the JDK and the operating system only.
 */
public interface HardwareAttestationProvider {

    HwTrustLevel trustLevel();

    boolean available();

    /**
     * Returns evidence only when this mechanism produced a real signature.
     * Returns null when the mechanism is absent or the signature command fails.
     */
    HwEvidence answerChallenge(HwChallengeContext context);

    @FunctionalInterface
    interface QuoteSource {
        byte[] sign(byte[] message);
    }

    record HwChallengeContext(byte[] serverNonce, String envId, byte[] kemIkm,
                              String daemonJarSha512, byte[] osKeystoreSecret) {
    }

    record HwEvidence(HwTrustLevel trustLevel, String pcrDigest) {
    }
}
