package com.studioquack.sqs.fuzz;

import com.code_intelligence.jazzer.api.FuzzedDataProvider;
import com.code_intelligence.jazzer.junit.FuzzTest;
import com.studioquack.common.security.envelope.Direction;
import com.studioquack.common.security.envelope.EnvelopeCrypto;
import com.studioquack.common.security.envelope.SecureEnvelope;

import java.security.GeneralSecurityException;

import static org.junit.jupiter.api.Assertions.assertFalse;

/** Malformed envelopes and command authenticators fail closed. */
class EnvelopeCryptoFuzzTest {

    @FuzzTest(maxDuration = "2s")
    void fuzzMalformed(FuzzedDataProvider data) throws Exception {
        fuzzOpen(data);
        fuzzCommandMac(data);
    }

    private static void fuzzOpen(FuzzedDataProvider data) throws Exception {
        SecureEnvelope env = SecureEnvelope.builder()
                .v(data.consumeInt())
                .alg(data.consumeString(64))
                .kemSchema(data.consumeString(64))
                .dir(data.consumeString(64))
                .envId(data.consumeString(64))
                .jobKey(data.consumeString(64))
                .issuedAtEpochMs(data.consumeBoolean() ? data.consumeLong() : null)
                .salt(data.consumeString(128))
                .nonce(data.consumeString(64))
                .aad(data.consumeString(256))
                .ciphertext(data.consumeString(512))
                .build();
        byte[] ikm = data.consumeBytes(48);
        String envId = data.consumeString(64);
        String jobKey = data.consumeString(64);
        long maxAgeMs = data.consumeLong();
        long nowEpochMs = data.consumeLong();
        reject(() -> EnvelopeCrypto.open(
                ikm, env, Direction.BE_TO_AGENT, envId, jobKey, maxAgeMs, nowEpochMs));
    }

    private static void fuzzCommandMac(FuzzedDataProvider data) {
        boolean accepted = EnvelopeCrypto.verifyCommandMacAny(
                data.consumeBytes(48),
                data.consumeString(64),
                data.consumeString(64),
                data.consumeString(32),
                data.consumeString(40),
                data.consumeString(256),
                data.consumeString(160));
        assertFalse(accepted);
    }

    private static void reject(Call call) throws Exception {
        try {
            call.run();
        } catch (IllegalArgumentException | GeneralSecurityException | SecurityException rejected) {
            return;
        }
    }

    @FunctionalInterface
    private interface Call {
        void run() throws Exception;
    }
}
