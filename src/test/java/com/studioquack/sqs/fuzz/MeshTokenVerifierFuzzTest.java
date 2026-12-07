package com.studioquack.sqs.fuzz;

import com.code_intelligence.jazzer.api.FuzzedDataProvider;
import com.code_intelligence.jazzer.junit.FuzzTest;
import com.studioquack.sqs.channel.wg.mesh.MeshIdentity;
import com.studioquack.sqs.channel.wg.mesh.MeshTokenVerifier;

import java.security.GeneralSecurityException;
import java.security.KeyPairGenerator;
import java.time.Clock;
import java.util.Arrays;
import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertTrue;

/** Malformed mesh tokens fail closed. */
class MeshTokenVerifierFuzzTest {

    private static final MeshTokenVerifier VERIFIER = verifier();

    @FuzzTest(maxDuration = "2s")
    void fuzzMalformedTokens(FuzzedDataProvider data) {
        String token = data.consumeBoolean()
                ? data.consumeString(768)
                : data.consumeString(220) + "." + data.consumeString(220) + "." + data.consumeString(220)
                        + (data.consumeBoolean() ? "." + data.consumeString(220) : "");
        assertTrue(VERIFIER.verify(token).isEmpty());
    }

    private static MeshTokenVerifier verifier() {
        MeshIdentity identity = new MeshIdentity();
        try {
            KeyPairGenerator ed25519 = KeyPairGenerator.getInstance("Ed25519");
            byte[] spki = ed25519.generateKeyPair().getPublic().getEncoded();
            byte[] raw = Arrays.copyOfRange(spki, spki.length - 32, spki.length);
            String edB64 = Base64.getEncoder().encodeToString(raw);
            String pqB64 = null;
            try {
                KeyPairGenerator mldsa = KeyPairGenerator.getInstance("ML-DSA-65");
                pqB64 = Base64.getEncoder().encodeToString(mldsa.generateKeyPair().getPublic().getEncoded());
            } catch (GeneralSecurityException unavailable) {
                pqB64 = null;
            }
            identity.update("local", edB64, pqB64, "local");
        } catch (GeneralSecurityException e) {
            throw new ExceptionInInitializerError(e);
        }
        return new MeshTokenVerifier(identity, Clock.systemUTC(), false);
    }
}
