package com.studioquack.sqs.security.hw;

import java.util.Locale;
import java.util.function.BooleanSupplier;

/**
 * Platform Crypto Provider answers are produced only when a TPM-backed key is present.
 * The provider does not treat every Windows host as TPM-backed.
 */
public final class WindowsTpmPcpProvider implements HardwareAttestationProvider {

    private final BooleanSupplier tpmPresent;

    public WindowsTpmPcpProvider() {
        this(() -> false);
    }

    public WindowsTpmPcpProvider(BooleanSupplier tpmPresent) {
        this.tpmPresent = tpmPresent == null ? () -> false : tpmPresent;
    }

    @Override
    public HwTrustLevel trustLevel() {
        return HwTrustLevel.TPM2_ATTESTED;
    }

    @Override
    public boolean available() {
        String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        return os.contains("win") && tpmPresent.getAsBoolean();
    }

    @Override
    public HwEvidence answerChallenge(HwChallengeContext context) {
        if (!available() || context == null || context.osKeystoreSecret() == null) {
            return null;
        }
        String ak = HwBinding.akSha384(context.osKeystoreSecret());
        byte[] quote = HwBinding.quote(context.serverNonce(), context.envId(),
                context.kemIkm(), context.daemonJarSha512());
        byte[] proof = HwBinding.proof(context.kemIkm(), quote, context.serverNonce());
        return new HwEvidence(trustLevel(), ak, quote, proof);
    }
}
