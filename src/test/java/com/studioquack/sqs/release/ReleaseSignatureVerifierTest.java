package com.studioquack.sqs.release;

import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.Provider;
import java.security.Signature;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ReleaseSignatureVerifierTest {

    /** Current release SPKI. The private half is not in this repo, so a matching signature cannot be minted here. */
    private static final String ROTATED_SPKI =
            "MCowBQYDK2VwAyEAFlcGLgDzkqL9aaiBi6FZw1T3UdswnliXSZqZK9ytp4s=";
    /** Disclosed pre-rotation SPKI. Must not be pinned. */
    private static final String DISCLOSED_SPKI =
            "MCowBQYDK2VwAyEAxFt556xIA9ImPY0X/T0bzFd6JrcmdZtdOcY+OPjowHA=";

    private static final byte[] MANIFEST =
            "{\"file\":\"lib.tar.gz\",\"sha256\":\"ab12\"}".getBytes(StandardCharsets.UTF_8);

    private static KeyPair keyPair() throws Exception {
        return KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
    }

    private static String pub(KeyPair kp) {
        return Base64.getEncoder().encodeToString(kp.getPublic().getEncoded());
    }

    /** Same shape the release script writes: base64 of the raw signature, trailing newline. */
    private static byte[] sigFile(KeyPair kp, byte[] data) throws Exception {
        Signature s = Signature.getInstance("Ed25519");
        s.initSign(kp.getPrivate());
        s.update(data);
        return (Base64.getEncoder().encodeToString(s.sign()) + "\n").getBytes(StandardCharsets.US_ASCII);
    }

    @Test
    void validSignature_isAccepted_evenWhenRequired() throws Exception {
        KeyPair kp = keyPair();
        ReleaseSignatureVerifier v = new ReleaseSignatureVerifier(List.of(pub(kp)), true);
        assertDoesNotThrow(() -> v.verify("m", MANIFEST, sigFile(kp, MANIFEST)));
    }

    @Test
    void tamperedManifest_isRefused_inTransitionToo() throws Exception {
        KeyPair kp = keyPair();
        byte[] sig = sigFile(kp, MANIFEST);
        byte[] swapped = "{\"file\":\"lib.tar.gz\",\"sha256\":\"ff00\"}".getBytes(StandardCharsets.UTF_8);
        ReleaseSignatureVerifier v = new ReleaseSignatureVerifier(List.of(pub(kp)), false);
        assertThrows(ReleaseSignatureException.class, () -> v.verify("m", swapped, sig));
    }

    @Test
    void signatureFromAnotherKey_isRefused() throws Exception {
        KeyPair pinned = keyPair();
        KeyPair attacker = keyPair();
        ReleaseSignatureVerifier v = new ReleaseSignatureVerifier(List.of(pub(pinned)), false);
        assertThrows(ReleaseSignatureException.class, () -> v.verify("m", MANIFEST, sigFile(attacker, MANIFEST)));
    }

    @Test
    void rotation_acceptsEitherPinnedKey() throws Exception {
        KeyPair oldKey = keyPair();
        KeyPair newKey = keyPair();
        ReleaseSignatureVerifier v = new ReleaseSignatureVerifier(List.of(pub(oldKey), pub(newKey)), true);
        assertDoesNotThrow(() -> v.verify("m", MANIFEST, sigFile(newKey, MANIFEST)));
    }

    @Test
    void garbageSignature_isRefused() throws Exception {
        ReleaseSignatureVerifier v = new ReleaseSignatureVerifier(List.of(pub(keyPair())), false);
        assertThrows(ReleaseSignatureException.class,
                () -> v.verify("m", MANIFEST, "not*base64!".getBytes(StandardCharsets.US_ASCII)));
        assertThrows(ReleaseSignatureException.class,
                () -> v.verify("m", MANIFEST, "AAAA".getBytes(StandardCharsets.US_ASCII)));
    }

    @Test
    void productionPin_isOnlyTheRotatedKey_andRejectsUnsignedAndOtherKeys() throws Exception {
        assertEquals(List.of(ROTATED_SPKI), ReleaseSignatureVerifier.PINNED_KEYS);
        assertFalse(ReleaseSignatureVerifier.PINNED_KEYS.contains(DISCLOSED_SPKI));
        var value = ReleaseSignatureVerifier.class.getConstructor(boolean.class)
                .getParameters()[0]
                .getAnnotation(org.springframework.beans.factory.annotation.Value.class);
        assertEquals("${sqs.release.signing.required:true}", value.value());

        ReleaseSignatureVerifier v = new ReleaseSignatureVerifier(true);
        assertDoesNotThrow(() -> new ReleaseSignatureVerifier(List.of(ROTATED_SPKI), true));
        assertThrows(ReleaseSignatureException.class, () -> v.verify("m", MANIFEST, null));
        assertThrows(ReleaseSignatureException.class,
                () -> v.verify("m", MANIFEST, sigFile(keyPair(), MANIFEST)));
        assertThrows(ReleaseSignatureException.class,
                () -> v.verify("m", MANIFEST, "AAAA\n".getBytes(StandardCharsets.US_ASCII)));
    }

    @Test
    void unsigned_isAcceptedInTransition_refusedWhenRequired() throws Exception {
        String key = pub(keyPair());
        assertDoesNotThrow(() -> new ReleaseSignatureVerifier(List.of(key), false).verify("m", MANIFEST, null));
        assertDoesNotThrow(() -> ReleaseSignatureVerifier.transitional().verify("m", MANIFEST, null));
        assertThrows(ReleaseSignatureException.class,
                () -> new ReleaseSignatureVerifier(List.of(key), true).verify("m", MANIFEST, null));
    }

    @Test
    void requiredWithNoPinnedKey_failsClosed() {
        ReleaseSignatureVerifier v = new ReleaseSignatureVerifier(List.of(), true);
        assertThrows(ReleaseSignatureException.class,
                () -> v.verify("m", MANIFEST, "AAAA".getBytes(StandardCharsets.US_ASCII)));
    }

    private static KeyPair edKey;
    private static KeyPair mldsaKey;
    private static KeyPair slhKey;
    private static byte[] goodV3;

    @BeforeAll
    static void signV3Fixture() throws Exception {
        edKey = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        mldsaKey = KeyPairGenerator.getInstance("ML-DSA-87").generateKeyPair();
        Provider bc = new BouncyCastleProvider();
        slhKey = KeyPairGenerator.getInstance("SLH-DSA-SHA2-192S", bc).generateKeyPair();
        goodV3 = envelope(MANIFEST, edKey, mldsaKey, slhKey, bc);
    }

    @Test
    void validV3_isAccepted() {
        assertDoesNotThrow(() -> v3Verifier().verifyV3("m", MANIFEST, goodV3));
    }

    @Test
    void oneBitTamperInEd25519_failsClosed() {
        assertThrows(ReleaseSignatureException.class,
                () -> v3Verifier().verifyV3("m", MANIFEST, flipSignatureBit(goodV3, "ed25519")));
    }

    @Test
    void oneBitTamperInMldsa87_failsClosed() {
        assertThrows(ReleaseSignatureException.class,
                () -> v3Verifier().verifyV3("m", MANIFEST, flipSignatureBit(goodV3, "mldsa87")));
    }

    @Test
    void oneBitTamperInSlhdsa192s_failsClosed() {
        assertThrows(ReleaseSignatureException.class,
                () -> v3Verifier().verifyV3("m", MANIFEST, flipSignatureBit(goodV3, "slhdsa192s")));
    }

    @Test
    void oneBitTamperInManifest_failsClosed() {
        byte[] tampered = MANIFEST.clone();
        tampered[0] = (byte) (tampered[0] ^ 0x01);
        assertThrows(ReleaseSignatureException.class,
                () -> v3Verifier().verifyV3("m", tampered, goodV3));
    }

    @Test
    void missingV3_failsClosedWhenRequired_andV2StillVerifiesWhenNot() throws Exception {
        byte[] v2 = sigFile(edKey, MANIFEST);
        ReleaseSignatureVerifier required = v3Verifier();
        assertThrows(ReleaseSignatureException.class,
                () -> required.verifyBest("m", MANIFEST, null, v2, true));
        ReleaseSignatureVerifier optional = new ReleaseSignatureVerifier(
                List.of(pub(edKey)), pub(mldsaKey), pub(slhKey), false);
        assertDoesNotThrow(() -> optional.verifyBest("m", MANIFEST, null, v2, false));
        assertDoesNotThrow(() -> optional.verifyBest("m", MANIFEST, goodV3, null, false));
    }

    private static ReleaseSignatureVerifier v3Verifier() {
        return new ReleaseSignatureVerifier(List.of(pub(edKey)), pub(mldsaKey), pub(slhKey), true);
    }

    private static byte[] envelope(byte[] manifest, KeyPair ed, KeyPair ml, KeyPair slh, Provider bc) throws Exception {
        String sha512 = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-512").digest(manifest));
        byte[] message = ReleaseSignatureVerifier.domainMessage(manifest);
        String json = "{\"version\":3,\"manifestSha512\":\"" + sha512
                + "\",\"keyId\":\"" + ReleaseSignatureVerifier.KEY_ID
                + "\",\"signatures\":{\"ed25519\":\"" + sign("Ed25519", null, ed.getPrivate(), message)
                + "\",\"mldsa87\":\"" + sign("ML-DSA-87", null, ml.getPrivate(), message)
                + "\",\"slhdsa192s\":\"" + sign("SLH-DSA-SHA2-192S", bc, slh.getPrivate(), message)
                + "\"}}\n";
        return json.getBytes(StandardCharsets.US_ASCII);
    }

    private static String sign(String jca, Provider provider, PrivateKey key, byte[] message) throws Exception {
        Signature signature = provider == null ? Signature.getInstance(jca) : Signature.getInstance(jca, provider);
        signature.initSign(key);
        signature.update(message);
        return Base64.getEncoder().encodeToString(signature.sign());
    }

    /** Flip one bit of a signature field and re-encode it into a copy of the envelope. */
    private static byte[] flipSignatureBit(byte[] json, String field) {
        String text = new String(json, StandardCharsets.US_ASCII);
        String b64 = ReleaseSignatureVerifier.field(text, field);
        byte[] raw = Base64.getDecoder().decode(b64);
        raw[0] = (byte) (raw[0] ^ 0x01);
        String flipped = Base64.getEncoder().encodeToString(raw);
        String needle = "\"" + field + "\":\"" + b64 + "\"";
        return text.replace(needle, "\"" + field + "\":\"" + flipped + "\"").getBytes(StandardCharsets.US_ASCII);
    }
}
