package com.studioquack.sqs.security.hw;

import java.util.Locale;
import java.util.function.BooleanSupplier;

/**
 * Secure Enclave answers are produced only when a local non-exportable key handle is present.
 * This build does not claim the enclave from the operating-system name alone.
 */
public final class MacOsSecureEnclaveProvider implements HardwareAttestationProvider {

    private final BooleanSupplier enclavePresent;

    public MacOsSecureEnclaveProvider() {
        this(() -> false);
    }

    public MacOsSecureEnclaveProvider(BooleanSupplier enclavePresent) {
        this.enclavePresent = enclavePresent == null ? () -> false : enclavePresent;
    }

    @Override
    public HwTrustLevel trustLevel() {
        return HwTrustLevel.SECURE_ENCLAVE;
    }

    @Override
    public boolean available() {
        String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        return os.contains("mac") && enclavePresent.getAsBoolean();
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
