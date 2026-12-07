package com.studioquack.sqs.security.hw;

import java.util.Base64;
import java.util.Collection;
import java.util.Objects;

/**
 * Picks the strongest mechanism that actually returned a signature.
 * A failed quote falls back to the software fingerprint and does not stop the daemon.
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
        if (osKeystoreSecret == null || osKeystoreSecret.length == 0) {
            throw new IllegalArgumentException("hardware attestation requires a local secret");
        }
        HardwareAttestationProvider.HwChallengeContext context =
                new HardwareAttestationProvider.HwChallengeContext(
                        nonce, envId, kemIkm, daemonJarSha512, osKeystoreSecret);
        HardwareAttestationProvider.HwEvidence evidence = select(context);
        if (evidence == null) {
            evidence = new HardwareAttestationProvider.HwEvidence(HwTrustLevel.HW_FINGERPRINT_BOUND, "");
        }
        if (requireTpm && evidence.trustLevel() == HwTrustLevel.HW_FINGERPRINT_BOUND) {
            // A missing quote keeps the software binding so startup continues.
        }
        String fingerprint = fingerprints.commitment(osKeystoreSecret, envId, signals);
        String ak = HwBinding.akSha384(osKeystoreSecret);
        String pcr = evidence.pcrDigest() == null ? "" : evidence.pcrDigest();
        byte[] quote = HwBinding.quote(nonce, envId, kemIkm, daemonJarSha512);
        byte[] proof = HwBinding.proof(kemIkm, quote, nonce, evidence.trustLevel().name(),
                ak, fingerprint, pcr, envId, daemonJarSha512);
        int signalCount = signals == null ? 0 : (int) signals.stream().filter(Objects::nonNull).count();
        return new HwWireProof(evidence.trustLevel().name(), ak, fingerprint, pcr,
                Base64.getUrlEncoder().withoutPadding().encodeToString(quote),
                Base64.getUrlEncoder().withoutPadding().encodeToString(proof),
                daemonJarSha512, signalCount, quote, proof);
    }

    public boolean verify(HwWireProof proof, byte[] nonce, String envId, byte[] kemIkm, String daemonJarSha512,
                          byte[] osKeystoreSecret, Collection<String> signals) {
        if (proof == null || nonce == null) {
            return false;
        }
        byte[] expectedQuote = HwBinding.quote(nonce, envId, kemIkm, daemonJarSha512);
        String fingerprint = fingerprints.commitment(osKeystoreSecret, envId, signals);
        byte[] expectedProof = HwBinding.proof(kemIkm, expectedQuote, nonce, proof.trustLevel(),
                proof.akPubSha384(), fingerprint, proof.pcrDigest(), envId, daemonJarSha512);
        if (!HwBinding.equal(expectedQuote, proof.quote()) || !HwBinding.equal(expectedProof, proof.proof())) {
            return false;
        }
        if (!Objects.equals(daemonJarSha512, proof.daemonJarSha512())) {
            return false;
        }
        return fingerprint.equals(proof.fingerprintHash());
    }

    private HardwareAttestationProvider.HwEvidence select(
            HardwareAttestationProvider.HwChallengeContext context) {
        if (linuxTpm != null && linuxTpm.available()) {
            HardwareAttestationProvider.HwEvidence evidence = linuxTpm.answerChallenge(context);
            if (evidence != null) {
                return evidence;
            }
        }
        if (secureEnclave != null && secureEnclave.available()) {
            HardwareAttestationProvider.HwEvidence evidence = secureEnclave.answerChallenge(context);
            if (evidence != null) {
                return evidence;
            }
        }
        if (windowsTpm != null && windowsTpm.available()) {
            HardwareAttestationProvider.HwEvidence evidence = windowsTpm.answerChallenge(context);
            if (evidence != null) {
                return evidence;
            }
        }
        return null;
    }

    public record HwWireProof(String trustLevel, String akPubSha384, String fingerprintHash,
                              String pcrDigest, String quoteB64, String proofB64, String daemonJarSha512,
                              int signalCount, byte[] quote, byte[] proof) {

        public String toJson() {
            return "{\"trustLevel\":\"" + trustLevel
                    + "\",\"akPubSha384\":\"" + akPubSha384
                    + "\",\"fingerprintHash\":\"" + fingerprintHash
                    + "\",\"pcrDigest\":\"" + pcrDigest
                    + "\",\"quoteB64\":\"" + quoteB64
                    + "\",\"proofB64\":\"" + proofB64
                    + "\",\"daemonJarSha512\":\"" + daemonJarSha512
                    + "\",\"signalCount\":" + signalCount + "}";
        }
    }
}
