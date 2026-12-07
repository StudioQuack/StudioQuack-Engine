package com.studioquack.sqs.channel.wg.mesh;

import org.bouncycastle.crypto.params.Ed25519PrivateKeyParameters;
import org.bouncycastle.crypto.params.Ed25519PublicKeyParameters;
import org.bouncycastle.crypto.params.MLDSAParameters;
import org.bouncycastle.crypto.params.MLDSAPrivateKeyParameters;
import org.bouncycastle.crypto.params.ParametersWithRandom;
import org.bouncycastle.crypto.signers.Ed25519Signer;
import org.bouncycastle.crypto.signers.MLDSASigner;
import org.bouncycastle.crypto.util.SubjectPublicKeyInfoFactory;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link MeshTokenVerifier} round-trip against throwaway Ed25519 keypairs, signing EXACTLY per the
 * backend's contract ({@code base64url(header).base64url(payload).base64url(sig)}, Ed25519 over the
 * ASCII bytes {@code "<headerB64>.<payloadB64>"}). This is the "forged/expired mesh token rejected"
 * acceptance on the daemon side: a valid token verifies and yields {@code sub}; a forged key, an
 * expired {@code exp}, a tampered payload, a wrong {@code iss}, a wrong {@code alg} and a missing
 * verification key are all rejected (fail closed).
 */
class MeshTokenVerifierTest {

    private static final String HEADER = "{\"alg\":\"EdDSA\",\"typ\":\"SQMT\"}";

    private final Ed25519PrivateKeyParameters signingKey =
            new Ed25519PrivateKeyParameters(new SecureRandom());
    private final Ed25519PublicKeyParameters verificationKey = signingKey.generatePublicKey();

    private MeshIdentity identityHolding(Ed25519PublicKeyParameters key) {
        MeshIdentity identity = new MeshIdentity();
        identity.update(null, Base64.getEncoder().encodeToString(key.getEncoded()), "self-env");
        return identity;
    }

    /** Signs the token: Ed25519 over the ASCII bytes "<headerB64>.<payloadB64>". */
    private static String sign(Ed25519PrivateKeyParameters key, String headerJson, String payloadJson) {
        String h = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(headerJson.getBytes(StandardCharsets.UTF_8));
        String p = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(payloadJson.getBytes(StandardCharsets.UTF_8));
        Ed25519Signer signer = new Ed25519Signer();
        signer.init(true, key);
        byte[] message = (h + "." + p).getBytes(StandardCharsets.US_ASCII);
        signer.update(message, 0, message.length);
        return h + "." + p + "." + Base64.getUrlEncoder().withoutPadding()
                .encodeToString(signer.generateSignature());
    }

    private static String payload(String iss, String sub, long exp) {
        return "{\"iss\":\"" + iss + "\",\"sub\":\"" + sub + "\","
                + "\"own\":\"0123456789abcdef\",\"iat\":" + (exp - 2100) + ",\"exp\":" + exp + ","
                + "\"jti\":\"3f6b2a90-1234-4bcd-9def-0123456789ab\"}";
    }

    @Test
    void validToken_verifies_andReturnsCallerEnvId() {
        long exp = System.currentTimeMillis() / 1000L + 2100;
        String token = sign(signingKey, HEADER, payload("sq-backend", "env-caller-1", exp));
        MeshTokenVerifier verifier = new MeshTokenVerifier(identityHolding(verificationKey));

        Optional<String> caller = verifier.verify(token);

        assertTrue(caller.isPresent(), "a correctly signed, unexpired token must verify");
        assertEquals("env-caller-1", caller.get(), "the caller identity is the sub claim");
        MeshTokenVerifier.Verification detailed = verifier.verifyDetailed(token);
        assertEquals(MeshTokenVerifier.Failure.NONE, detailed.failure());
        assertEquals(exp, detailed.expiresAtEpochSeconds());
        assertEquals("0123456789abcdef", detailed.ownerId());
        assertEquals(null, detailed.certThumbprint());
    }

    @Test
    void cnfThumbprint_isParsed_andAbsentCnfStaysNull() {
        long exp = System.currentTimeMillis() / 1000L + 2100;
        String withCnf = sign(signingKey, HEADER, "{\"iss\":\"sq-backend\",\"sub\":\"env-caller-1\","
                + "\"exp\":" + exp + ",\"cnf\":{\"x5t#S256\":\"abc_-_thumb\"}}");
        MeshTokenVerifier.Verification parsed =
                new MeshTokenVerifier(identityHolding(verificationKey)).verifyDetailed(withCnf);
        assertTrue(parsed.ok());
        assertEquals(null, parsed.ownerId());
        assertEquals("abc_-_thumb", parsed.certThumbprint());
    }

    @Test
    void cnfWithoutThumbprint_isMalformed() {
        long exp = System.currentTimeMillis() / 1000L + 2100;
        MeshTokenVerifier verifier = new MeshTokenVerifier(identityHolding(verificationKey));
        String empty = sign(signingKey, HEADER, "{\"iss\":\"sq-backend\",\"sub\":\"env-caller-1\","
                + "\"exp\":" + exp + ",\"cnf\":{}}");
        assertEquals(MeshTokenVerifier.Failure.MALFORMED, verifier.verifyDetailed(empty).failure());
        String blank = sign(signingKey, HEADER, "{\"iss\":\"sq-backend\",\"sub\":\"env-caller-1\","
                + "\"exp\":" + exp + ",\"cnf\":{\"x5t#S256\":\"\"}}");
        assertEquals(MeshTokenVerifier.Failure.MALFORMED, verifier.verifyDetailed(blank).failure());
    }

    @Test
    void tokenWithinExpiryLeeway_stillVerifies() {
        // exp 30s in the past is inside the 60s leeway — clock skew must not reject a live token.
        long exp = System.currentTimeMillis() / 1000L - 30;
        String token = sign(signingKey, HEADER, payload("sq-backend", "env-caller-1", exp));
        assertTrue(new MeshTokenVerifier(identityHolding(verificationKey)).verify(token).isPresent());
    }

    @Test
    void forgedToken_signedByAWrongKey_isRejected() {
        Ed25519PrivateKeyParameters forger = new Ed25519PrivateKeyParameters(new SecureRandom());
        long exp = System.currentTimeMillis() / 1000L + 2100;
        String forged = sign(forger, HEADER, payload("sq-backend", "env-caller-1", exp));

        MeshTokenVerifier.Verification v =
                new MeshTokenVerifier(identityHolding(verificationKey)).verifyDetailed(forged);

        assertFalse(v.ok());
        assertEquals(MeshTokenVerifier.Failure.BAD_SIGNATURE, v.failure());
    }

    @Test
    void expiredToken_isRejected_andReportsExpiryAgainstTheClock() {
        long exp = System.currentTimeMillis() / 1000L - 3600; // an hour past, beyond the leeway
        String expired = sign(signingKey, HEADER, payload("sq-backend", "env-caller-1", exp));

        MeshTokenVerifier.Verification v =
                new MeshTokenVerifier(identityHolding(verificationKey)).verifyDetailed(expired);

        assertFalse(v.ok());
        assertEquals(MeshTokenVerifier.Failure.EXPIRED, v.failure());
        assertEquals(exp, v.expiresAtEpochSeconds(),
                "the denial message needs the token's exp to state expiry vs the daemon clock");
    }

    @Test
    void tamperedPayload_isRejected() {
        long exp = System.currentTimeMillis() / 1000L + 2100;
        String genuine = sign(signingKey, HEADER, payload("sq-backend", "env-caller-1", exp));
        // Swap the payload segment for a DIFFERENT (well-formed) one after signing: the signature
        // no longer covers the content — the classic privilege-escalation attempt (sub rewrite).
        String[] seg = genuine.split("\\.");
        String swappedPayload = Base64.getUrlEncoder().withoutPadding().encodeToString(
                payload("sq-backend", "env-admin", exp).getBytes(StandardCharsets.UTF_8));
        String tampered = seg[0] + "." + swappedPayload + "." + seg[2];

        MeshTokenVerifier.Verification v =
                new MeshTokenVerifier(identityHolding(verificationKey)).verifyDetailed(tampered);

        assertFalse(v.ok(), "a tampered payload must not verify");
        assertEquals(MeshTokenVerifier.Failure.BAD_SIGNATURE, v.failure());
    }

    @Test
    void wrongIssuer_isRejected() {
        long exp = System.currentTimeMillis() / 1000L + 2100;
        String token = sign(signingKey, HEADER, payload("not-the-backend", "env-caller-1", exp));

        MeshTokenVerifier.Verification v =
                new MeshTokenVerifier(identityHolding(verificationKey)).verifyDetailed(token);

        assertFalse(v.ok());
        assertEquals(MeshTokenVerifier.Failure.WRONG_ISSUER, v.failure());
    }

    @Test
    void wrongAlgorithm_isRejected() {
        long exp = System.currentTimeMillis() / 1000L + 2100;
        String token = sign(signingKey, "{\"alg\":\"none\",\"typ\":\"SQMT\"}",
                payload("sq-backend", "env-caller-1", exp));

        MeshTokenVerifier.Verification v =
                new MeshTokenVerifier(identityHolding(verificationKey)).verifyDetailed(token);

        assertFalse(v.ok());
        assertEquals(MeshTokenVerifier.Failure.WRONG_ALGORITHM, v.failure());
    }

    @Test
    void missingVerificationKey_isRejected() {
        long exp = System.currentTimeMillis() / 1000L + 2100;
        String token = sign(signingKey, HEADER, payload("sq-backend", "env-caller-1", exp));

        // An identity the (no-signing) handshake left empty: cross-env identity is unavailable.
        MeshTokenVerifier.Verification v = new MeshTokenVerifier(new MeshIdentity()).verifyDetailed(token);

        assertFalse(v.ok());
        assertEquals(MeshTokenVerifier.Failure.NO_VERIFICATION_KEY, v.failure());
    }

    @Test
    void malformedTokens_areRejected() {
        MeshTokenVerifier verifier = new MeshTokenVerifier(identityHolding(verificationKey));

        assertEquals(MeshTokenVerifier.Failure.MALFORMED, verifier.verifyDetailed(null).failure());
        assertEquals(MeshTokenVerifier.Failure.MALFORMED, verifier.verifyDetailed("").failure());
        assertEquals(MeshTokenVerifier.Failure.MALFORMED, verifier.verifyDetailed("two.segments").failure());
        assertEquals(MeshTokenVerifier.Failure.MALFORMED, verifier.verifyDetailed("a.b.c.d").failure());
        assertEquals(MeshTokenVerifier.Failure.MALFORMED,
                verifier.verifyDetailed("!!!.!!!.!!!").failure());
    }

    @Test
    void missingOrWrongTypHeader_isRejected() {
        long exp = System.currentTimeMillis() / 1000L + 2100;
        MeshTokenVerifier verifier = new MeshTokenVerifier(identityHolding(verificationKey));

        String noTyp = sign(signingKey, "{\"alg\":\"EdDSA\"}",
                payload("sq-backend", "env-caller-1", exp));
        assertEquals(MeshTokenVerifier.Failure.MALFORMED, verifier.verifyDetailed(noTyp).failure());

        String jwtTyp = sign(signingKey, "{\"alg\":\"EdDSA\",\"typ\":\"JWT\"}",
                payload("sq-backend", "env-caller-1", exp));
        assertEquals(MeshTokenVerifier.Failure.MALFORMED, verifier.verifyDetailed(jwtTyp).failure());
    }

    @Test
    void sqmt2_requiresBothSignatures_andClassicalTokenStaysAcceptedUntilRequired() throws Exception {
        MLDSAPrivateKeyParameters pq = new MLDSAPrivateKeyParameters(
                MLDSAParameters.ml_dsa_65, new byte[32]);
        String pqSpki = Base64.getEncoder().encodeToString(
                SubjectPublicKeyInfoFactory.createSubjectPublicKeyInfo(pq.getPublicKeyParameters()).getEncoded());
        MeshIdentity identity = new MeshIdentity();
        identity.update(null, Base64.getEncoder().encodeToString(verificationKey.getEncoded()), pqSpki, "self");
        long exp = System.currentTimeMillis() / 1000L + 2100;
        String token = signV2(signingKey, pq, payload("sq-backend", "env-caller-1", exp), "thumb384");
        MeshTokenVerifier verifier = new MeshTokenVerifier(identity);
        MeshTokenVerifier.Verification ok = verifier.verifyDetailed(token);
        assertTrue(ok.ok());
        assertEquals("env-caller-1", ok.callerEnvId());
        assertEquals("thumb384", ok.certThumbprintSha384());

        String[] parts = token.split("\\.");
        byte[] flipped = Base64.getUrlDecoder().decode(parts[3]);
        flipped[10] ^= 0x01;
        parts[3] = Base64.getUrlEncoder().withoutPadding().encodeToString(flipped);
        assertEquals(MeshTokenVerifier.Failure.BAD_SIGNATURE,
                verifier.verifyDetailed(String.join(".", parts)).failure());

        String classical = sign(signingKey, HEADER, payload("sq-backend", "env-caller-1", exp));
        assertTrue(verifier.verify(classical).isPresent());
        MeshTokenVerifier strict = new MeshTokenVerifier(identity, Clock.fixed(Instant.now(), ZoneOffset.UTC), true);
        assertEquals(MeshTokenVerifier.Failure.CLASSICAL_TOKEN, strict.verifyDetailed(classical).failure());
        assertTrue(strict.verify(token).isPresent());
    }

    @Test
    void sqmt2WithoutCnf_isRejectedOnlyWhenPqTokensAreRequired() throws Exception {
        MLDSAPrivateKeyParameters pq = new MLDSAPrivateKeyParameters(
                MLDSAParameters.ml_dsa_65, new byte[32]);
        String pqSpki = Base64.getEncoder().encodeToString(
                SubjectPublicKeyInfoFactory.createSubjectPublicKeyInfo(pq.getPublicKeyParameters()).getEncoded());
        MeshIdentity identity = new MeshIdentity();
        identity.update(null, Base64.getEncoder().encodeToString(verificationKey.getEncoded()), pqSpki, "self");
        long exp = System.currentTimeMillis() / 1000L + 2100;
        String token = signV2(signingKey, pq, payload("sq-backend", "env-caller-1", exp), null);
        assertTrue(new MeshTokenVerifier(identity).verify(token).isPresent());
        MeshTokenVerifier strict = new MeshTokenVerifier(identity, Clock.systemUTC(), true);
        assertEquals(MeshTokenVerifier.Failure.MALFORMED, strict.verifyDetailed(token).failure());
        String classical = sign(signingKey, HEADER, payload("sq-backend", "env-caller-1", exp));
        assertTrue(new MeshTokenVerifier(identity).verify(classical).isPresent());
    }

    private static String signV2(Ed25519PrivateKeyParameters ed, MLDSAPrivateKeyParameters pq,
                                 String payloadJson, String sha384) throws Exception {
        String headerJson = "{\"alg\":\"Ed25519+ML-DSA-65\",\"typ\":\"SQMT2\"}";
        String payload = sha384 == null ? payloadJson
                : payloadJson.substring(0, payloadJson.length() - 1)
                + ",\"cnf\":{\"x5t#S384\":\"" + sha384 + "\"}}";
        String h = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(headerJson.getBytes(StandardCharsets.UTF_8));
        String p = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(payload.getBytes(StandardCharsets.UTF_8));
        byte[] message = (h + "." + p).getBytes(StandardCharsets.US_ASCII);
        Ed25519Signer edSigner = new Ed25519Signer();
        edSigner.init(true, ed);
        edSigner.update(message, 0, message.length);
        MLDSASigner pqSigner = new MLDSASigner();
        pqSigner.init(true, new ParametersWithRandom(pq, new SecureRandom()));
        pqSigner.update(message, 0, message.length);
        return h + "." + p + "."
                + Base64.getUrlEncoder().withoutPadding().encodeToString(edSigner.generateSignature())
                + "." + Base64.getUrlEncoder().withoutPadding().encodeToString(pqSigner.generateSignature());
    }
}
