package com.studioquack.sqs.security.hw;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HardwareAttestationServiceTest {

    private static final String SERIAL = "SERIAL-DO-NOT-LEAK-9f3a";
    private static final String MACHINE = "machine-id-DO-NOT-LEAK";

    @Test
    void proofContainsNoRawSerialAndRejectsATamperedNonceOrJar() {
        HardwareAttestationService service = service(false, false, false);
        byte[] nonce = new byte[32];
        Arrays.fill(nonce, (byte) 0x11);
        byte[] kem = new byte[32];
        Arrays.fill(kem, (byte) 0x22);
        byte[] secret = "os-keystore-secret".getBytes(StandardCharsets.UTF_8);
        List<String> signals = List.of(SERIAL, MACHINE);
        HardwareAttestationService.HwWireProof proof = service.answer(
                nonce, "env-hw", kem, "jar-sha", secret, signals);
        String json = proof.toJson();
        assertFalse(json.contains(SERIAL));
        assertFalse(json.contains(MACHINE));
        assertTrue(json.contains("HW_FINGERPRINT_BOUND"));
        assertTrue(service.verify(proof, nonce, "env-hw", kem, "jar-sha", secret, signals));

        byte[] tampered = nonce.clone();
        tampered[0] ^= 0x01;
        assertFalse(service.verify(proof, tampered, "env-hw", kem, "jar-sha", secret, signals));
        assertFalse(service.verify(proof, nonce, "env-hw", kem, "other-jar", secret, signals));
        assertFalse(service.verify(proof, nonce, "env-hw", kem, "jar-sha", secret, List.of("other-signal")));

        HardwareAttestationService.HwWireProof forgedTrust = new HardwareAttestationService.HwWireProof(
                "TPM2_ATTESTED", proof.akPubSha384(), proof.fingerprintHash(), proof.pcrDigest(),
                proof.quoteB64(), proof.proofB64(), proof.daemonJarSha512(), proof.signalCount(),
                proof.quote(), proof.proof());
        assertFalse(service.verify(forgedTrust, nonce, "env-hw", kem, "jar-sha", secret, signals));
    }

    @Test
    void missingQuoteFallsBackToSoftwareBinding() {
        HardwareAttestationService service = service(true, true, false);
        byte[] nonce = new byte[32];
        HardwareAttestationService.HwWireProof proof = service.answer(
                nonce, "env-hw", new byte[32], "jar-sha", new byte[]{1}, List.of("serial"));
        assertEquals("HW_FINGERPRINT_BOUND", proof.trustLevel());
        assertFalse(proof.toJson().contains("serial"));
    }

    @Test
    void presentQuoteSelectsTpmTrustWithoutLeakingSerials() {
        HardwareAttestationService service = service(true, true, true);
        byte[] nonce = new byte[32];
        Arrays.fill(nonce, (byte) 0x7);
        HardwareAttestationService.HwWireProof proof = service.answer(
                nonce, "env-hw", new byte[32], "jar-sha", new byte[]{9, 8, 7}, List.of(SERIAL));
        assertEquals("TPM2_ATTESTED", proof.trustLevel());
        assertFalse(proof.pcrDigest().isBlank());
        assertFalse(proof.toJson().contains(SERIAL));
        assertTrue(service.verify(proof, nonce, "env-hw", new byte[32], "jar-sha",
                new byte[]{9, 8, 7}, List.of(SERIAL)));
    }

    private static HardwareAttestationService service(boolean requireTpm, boolean devicePresent, boolean quoteOk) {
        return new HardwareAttestationService(
                requireTpm,
                new LinuxTpmAttestationProvider(() -> devicePresent, () -> false,
                        message -> quoteOk ? new byte[]{1, 2, 3, 4} : null),
                new MacOsSecureEnclaveProvider(message -> null),
                new WindowsTpmPcpProvider(message -> null),
                new HardwareFingerprintProvider());
    }
}
