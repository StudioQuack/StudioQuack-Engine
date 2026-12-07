package com.studioquack.sqs.security.hw;

import java.util.Locale;

/**
 * Reports TPM trust only when a quote command returns a signature.
 * A failed or missing command yields no evidence.
 */
public final class WindowsTpmPcpProvider implements HardwareAttestationProvider {

    private final QuoteSource quotes;

    public WindowsTpmPcpProvider() {
        this(OsTpmQuote::attempt);
    }

    public WindowsTpmPcpProvider(QuoteSource quotes) {
        this.quotes = quotes == null ? message -> null : quotes;
    }

    @Override
    public HwTrustLevel trustLevel() {
        return HwTrustLevel.TPM2_ATTESTED;
    }

    @Override
    public boolean available() {
        return System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("win");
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
}
