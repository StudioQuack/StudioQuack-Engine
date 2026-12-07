package com.studioquack.sqs.security.hw;

import java.util.Locale;

/**
 * Reports Secure Enclave only when a signer returns a signature.
 * A failed or missing signer yields no evidence.
 */
public final class MacOsSecureEnclaveProvider implements HardwareAttestationProvider {

    private final QuoteSource quotes;

    public MacOsSecureEnclaveProvider() {
        this(MacOsSecureEnclaveProvider::attempt);
    }

    public MacOsSecureEnclaveProvider(QuoteSource quotes) {
        this.quotes = quotes == null ? message -> null : quotes;
    }

    @Override
    public HwTrustLevel trustLevel() {
        return HwTrustLevel.SECURE_ENCLAVE;
    }

    @Override
    public boolean available() {
        return System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("mac");
    }

    @Override
    public HwEvidence answerChallenge(HwChallengeContext context) {
        if (!available() || context == null) {
            return null;
        }
        byte[] message = HwBinding.quote(context.serverNonce(), context.envId(),
                context.kemIkm(), context.daemonJarSha512());
        byte[] signature = quotes.sign(message);
        if (signature == null || signature.length == 0) {
            return null;
        }
        return new HwEvidence(trustLevel(), HwBinding.hex(HwBinding.sha384(signature)));
    }

    /**
     * Returns a signature only from a non-interactive command. No command is claimed here.
     */
    static byte[] attempt(byte[] message) {
        return null;
    }
}
