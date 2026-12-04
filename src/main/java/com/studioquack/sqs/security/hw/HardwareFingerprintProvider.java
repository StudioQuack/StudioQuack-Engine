package com.studioquack.sqs.security.hw;

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.TreeSet;

/**
 * Turns local hardware signals into an env-salted HKDF-SHA384 commitment.
 * The commitment is the only value that leaves the host.
 */
public final class HardwareFingerprintProvider implements HardwareAttestationProvider {

    @Override
    public HwTrustLevel trustLevel() {
        return HwTrustLevel.HW_FINGERPRINT_BOUND;
    }

    @Override
    public boolean available() {
        return true;
    }

    @Override
    public HwEvidence answerChallenge(HwChallengeContext context) {
        if (context == null || context.osKeystoreSecret() == null) {
            return null;
        }
        String ak = HwBinding.akSha384(context.osKeystoreSecret());
        byte[] quote = HwBinding.quote(context.serverNonce(), context.envId(),
                context.kemIkm(), context.daemonJarSha512());
        byte[] proof = HwBinding.proof(context.kemIkm(), quote, context.serverNonce());
        return new HwEvidence(trustLevel(), ak, quote, proof);
    }

    /**
     * {@code HKDF-SHA384(osKeystoreSecret, salt=envId, info="sq-hw-fp-v1|" + canonicalSignals)}.
     */
    public String commitment(byte[] osKeystoreSecret, String envId, Collection<String> signals) {
        if (osKeystoreSecret == null || osKeystoreSecret.length == 0 || envId == null || envId.isBlank()) {
            throw new IllegalArgumentException("hardware fingerprint requires a local secret and env id");
        }
        byte[] out = HwBinding.hkdfSha384(
                osKeystoreSecret,
                envId.getBytes(StandardCharsets.UTF_8),
                "sq-hw-fp-v1|" + canonical(signals));
        return HwBinding.hex(out);
    }

    public static String canonical(Collection<String> signals) {
        TreeSet<String> ordered = new TreeSet<>();
        if (signals != null) {
            for (String signal : signals) {
                if (signal != null && !signal.isBlank()) {
                    ordered.add(signal.trim());
                }
            }
        }
        return String.join("|", ordered);
    }
}
