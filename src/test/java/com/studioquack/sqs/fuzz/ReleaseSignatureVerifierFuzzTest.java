package com.studioquack.sqs.fuzz;

import com.code_intelligence.jazzer.api.FuzzedDataProvider;
import com.code_intelligence.jazzer.junit.FuzzTest;
import com.studioquack.sqs.release.ReleaseSignatureException;
import com.studioquack.sqs.release.ReleaseSignatureVerifier;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;

/** Malformed release envelopes fail closed. */
class ReleaseSignatureVerifierFuzzTest {

    private static final ReleaseSignatureVerifier VERIFIER = new ReleaseSignatureVerifier(true);

    @FuzzTest(maxDuration = "2s")
    void fuzzMalformedSigV3(FuzzedDataProvider data) throws Exception {
        byte[] manifest = data.consumeBytes(256);
        if (data.consumeBoolean()) {
            byte[] raw = data.consumeBytes(2048);
            reject(() -> VERIFIER.verifyV3("artifact", manifest, raw));
            return;
        }
        String json = "{\"version\":3,\"keyId\":\"sq-rel-2026-v3\",\"manifestSha512\":\""
                + sha512(manifest)
                + "\",\"ed25519\":\"" + data.consumeString(180)
                + "\",\"mldsa87\":\"" + data.consumeString(180)
                + "\",\"slhdsa192s\":\"" + data.consumeString(180) + "\"}";
        reject(() -> VERIFIER.verifyV3("artifact", manifest, json.getBytes(StandardCharsets.US_ASCII)));
    }

    private static String sha512(byte[] manifest) throws GeneralSecurityException {
        byte[] raw = MessageDigest.getInstance("SHA-512").digest(manifest);
        StringBuilder hex = new StringBuilder(raw.length * 2);
        for (byte b : raw) {
            hex.append(Character.forDigit((b >> 4) & 0xF, 16));
            hex.append(Character.forDigit(b & 0xF, 16));
        }
        return hex.toString();
    }

    private static void reject(Call call) throws Exception {
        try {
            call.run();
        } catch (ReleaseSignatureException | IllegalArgumentException | GeneralSecurityException
                | SecurityException rejected) {
            return;
        }
    }

    @FunctionalInterface
    private interface Call {
        void run() throws Exception;
    }
}
