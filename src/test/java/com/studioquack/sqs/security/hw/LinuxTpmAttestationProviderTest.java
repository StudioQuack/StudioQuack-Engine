package com.studioquack.sqs.security.hw;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LinuxTpmAttestationProviderTest {

    @Test
    void quoteSignatureSelectsTpmAndAFailedQuoteSelectsNothing() {
        LinuxTpmAttestationProvider quoted = new LinuxTpmAttestationProvider(
                () -> true, () -> false, message -> new byte[]{7, 7, 7});
        HardwareAttestationProvider.HwEvidence evidence = quoted.answerChallenge(context());
        assertEquals(HwTrustLevel.TPM2_ATTESTED, evidence.trustLevel());
        assertTrue(evidence.pcrDigest() != null && !evidence.pcrDigest().isBlank());

        LinuxTpmAttestationProvider azure = new LinuxTpmAttestationProvider(
                () -> true, () -> true, message -> new byte[]{8});
        assertEquals(HwTrustLevel.TPM2_AZURE_ATTESTED, azure.answerChallenge(context()).trustLevel());

        LinuxTpmAttestationProvider failed = new LinuxTpmAttestationProvider(
                () -> true, () -> false, message -> null);
        assertNull(failed.answerChallenge(context()));
        assertNull(new LinuxTpmAttestationProvider(() -> true, () -> true, message -> new byte[0])
                .answerChallenge(context()));
        assertNull(new LinuxTpmAttestationProvider(() -> false, () -> true, message -> new byte[]{1})
                .answerChallenge(context()));
    }

    private static HardwareAttestationProvider.HwChallengeContext context() {
        return new HardwareAttestationProvider.HwChallengeContext(
                new byte[32], "env", new byte[32], "jar", new byte[]{1});
    }
}
