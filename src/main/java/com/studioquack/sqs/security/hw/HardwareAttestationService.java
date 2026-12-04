package com.studioquack.sqs.security.hw;

import java.util.Base64;
import java.util.Collection;
import java.util.Objects;

/**
 * Picks the strongest available hardware mechanism and builds a proof that
 * contains only hashes. A host that must present a TPM refuses a fingerprint fallback.
 */
public final class HardwareAttestationService {

    private final boolean requireTpm;
    private final LinuxTpmAttestationProvider linuxTpm;
    private final MacOsSecureEnclaveProvider secureEnclave;
    private final WindowsTpmPcpProvider windowsTpm;
    private final HardwareFingerprintProvider fingerprints;

    public HardwareAttestationService(boolean requireTpm,
                                      LinuxTpmAttestationProvider linuxTpm,
                                      MacOsSecureEnclaveProvider secureEnclave,
                                      WindowsTpmPcpProvider windowsTpm,
                                      HardwareFingerprintProvider fingerprints) {
        this.requireTpm = requireTpm;
        this.linuxTpm = linuxTpm;
        this.secureEnclave = secureEnclave;
        this.windowsTpm = windowsTpm;
        this.fingerprints = fingerprints;
    }

    public HwWireProof answer(byte[] nonce, String envId, byte[] kemIkm, String daemonJarSha512,
                              byte[] osKeystoreSecret, Collection<String> signals) {
        if (nonce == null || nonce.length != 32) {
            throw new IllegalArgumentException("hardware challenge nonce must be 32 bytes");
        }
        HardwareAttestationProvider provider = select();
        HwTrustLevel level = provider.trustLevel();
        if (requireTpm && (level == HwTrustLevel.HW_FINGERPRINT_BOUND || level == HwTrustLevel.UNVERIFIED_DEV)) {
            throw new IllegalStateException("hardware attestation device required");
        }
        HardwareAttestationProvider.HwEvidence evidence = provider.answerChallenge(
                new HardwareAttestationProvider.HwChallengeContext(
                        nonce, envId, kemIkm, daemonJarSha512, osKeystoreSecret));
        if (evidence == null) {
            throw new IllegalStateException("hardware attestation produced no evidence");
        }
        String fingerprint = fingerprints.commitment(osKeystoreSecret, envId, signals);
        int signalCount = signals == null ? 0 : (int) signals.stream().filter(Objects::nonNull).count();
        return new HwWireProof(evidence.trustLevel().name(), evidence.akPubSha384(), fingerprint,
                Base64.getUrlEncoder().withoutPadding().encodeToString(evidence.quote()),
                Base64.getUrlEncoder().withoutPadding().encodeToString(evidence.proof()),
                daemonJarSha512, signalCount, evidence.quote(), evidence.proof());
    }

    public boolean verify(HwWireProof proof, byte[] nonce, String envId, byte[] kemIkm, String daemonJarSha512,
                          byte[] osKeystoreSecret, Collection<String> signals) {
        if (proof == null || nonce == null) {
            return false;
        }
        byte[] expectedQuote = HwBinding.quote(nonce, envId, kemIkm, daemonJarSha512);
        byte[] expectedProof = HwBinding.proof(kemIkm, expectedQuote, nonce);
        if (!HwBinding.equal(expectedQuote, proof.quote()) || !HwBinding.equal(expectedProof, proof.proof())) {
            return false;
        }
        if (!Objects.equals(daemonJarSha512, proof.daemonJarSha512())) {
            return false;
        }
        String fingerprint = fingerprints.commitment(osKeystoreSecret, envId, signals);
        return fingerprint.equals(proof.fingerprintHash());
    }

    private HardwareAttestationProvider select() {
        if (linuxTpm != null && linuxTpm.available()) {
            return linuxTpm;
        }
        if (secureEnclave != null && secureEnclave.available()) {
            return secureEnclave;
        }
        if (windowsTpm != null && windowsTpm.available()) {
            return windowsTpm;
        }
        if (requireTpm) {
            throw new IllegalStateException("hardware attestation device required");
        }
        return fingerprints;
    }

    public record HwWireProof(String trustLevel, String akPubSha384, String fingerprintHash,
                              String quoteB64, String proofB64, String daemonJarSha512,
                              int signalCount, byte[] quote, byte[] proof) {

        public String toJson() {
            return "{\"trustLevel\":\"" + trustLevel
                    + "\",\"akPubSha384\":\"" + akPubSha384
                    + "\",\"fingerprintHash\":\"" + fingerprintHash
                    + "\",\"quoteB64\":\"" + quoteB64
                    + "\",\"proofB64\":\"" + proofB64
                    + "\",\"daemonJarSha512\":\"" + daemonJarSha512
                    + "\",\"signalCount\":" + signalCount + "}";
        }
    }
}
