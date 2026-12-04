package com.studioquack.sqs.security.hw;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HardwareAttestationServiceTest {

    private static final String SERIAL = "SERIAL-DO-NOT-LEAK-9f3a";
    private static final String MACHINE = "machine-id-DO-NOT-LEAK";

    @Test
    void proofContainsNoRawSerialAndRejectsATamperedNonceOrJar() {
        HardwareAttestationService service = service(false, false);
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
    }

    @Test
    void tpmRequiredHostRefusesFingerprintFallback() {
        HardwareAttestationService service = service(true, false);
        byte[] nonce = new byte[32];
        assertThrows(IllegalStateException.class, () -> service.answer(
                nonce, "env-hw", new byte[32], "jar-sha", new byte[]{1}, List.of("serial")));
    }

    @Test
    void presentTpmSelectsTpmTrustWithoutLeakingSerials() {
        HardwareAttestationService service = service(true, true);
        byte[] nonce = new byte[32];
        Arrays.fill(nonce, (byte) 0x7);
        HardwareAttestationService.HwWireProof proof = service.answer(
                nonce, "env-hw", new byte[32], "jar-sha", new byte[]{9, 8, 7}, List.of(SERIAL));
        assertEquals("TPM2_ATTESTED", proof.trustLevel());
        assertFalse(proof.toJson().contains(SERIAL));
        assertTrue(service.verify(proof, nonce, "env-hw", new byte[32], "jar-sha",
                new byte[]{9, 8, 7}, List.of(SERIAL)));
    }

    private static HardwareAttestationService service(boolean requireTpm, boolean tpmPresent) {
        return new HardwareAttestationService(
                requireTpm,
                new LinuxTpmAttestationProvider(() -> tpmPresent, () -> false),
                new MacOsSecureEnclaveProvider(() -> false),
                new WindowsTpmPcpProvider(() -> false),
                new HardwareFingerprintProvider());
    }
}
