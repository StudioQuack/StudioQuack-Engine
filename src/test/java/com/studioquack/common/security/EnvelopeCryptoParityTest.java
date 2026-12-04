package com.studioquack.common.security;

import com.studioquack.common.security.envelope.DaemonAuthCredential;
import com.studioquack.common.security.envelope.Direction;
import com.studioquack.common.security.envelope.EnvelopeCrypto;
import com.studioquack.common.security.envelope.HybridKemEnrolment;
import com.studioquack.common.security.envelope.HybridKemPrimitive;
import com.studioquack.common.security.envelope.KemEncapsulation;
import com.studioquack.common.security.envelope.KemKeypair;
import com.studioquack.common.security.envelope.KemSchema;
import com.studioquack.common.security.envelope.MlKem1024Primitive;
import com.studioquack.common.security.envelope.SecureEnvelope;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Proves the vendored {@link EnvelopeCrypto} is wire-compatible with the unchanged peer copy */
class EnvelopeCryptoParityTest {

    private static final HexFormat HEX = HexFormat.of();

    /** A 32-byte IKM (content is irrelevant to the layout assertions). */
    private static byte[] ikm() {
        byte[] k = new byte[32];
        for (int i = 0; i < k.length; i++) {
            k[i] = (byte) (0x40 + i);
        }
        return k;
    }

    @Test
    void aad_byte_layout_matches_fixed_known_answer() {
        // v=1, kemSchema=PRESHARED_HASH(ord 0), dir=AGENT_TO_BE(ord 1), envId, jobKey.
        byte[] aad = EnvelopeCrypto.buildAad(
                EnvelopeCrypto.WIRE_VERSION, KemSchema.PRESHARED_HASH, Direction.AGENT_TO_BE,
                "env-kat-0001", "42");
        assertEquals("0100010000000c656e762d6b61742d30303031000000023432", HEX.formatHex(aad),
                "AAD layout must be [u8 v][u8 kemOrd][u8 dirOrd][u32be envLen][env][u32be jobLen][job]");
    }

    @Test
    void aad_byte_layout_matches_independent_serialisation() {
        String envId = "some-env";
        String jobKey = "job-7";
        byte[] expected = independentAad(1, 0, 1, envId, jobKey);
        byte[] actual = EnvelopeCrypto.buildAad(1, KemSchema.PRESHARED_HASH, Direction.AGENT_TO_BE, envId, jobKey);
        assertArrayEquals(expected, actual);
    }

    @Test
    void enum_ordinals_are_pinned() {
        // The AAD pins ordinals directly — a reorder would silently break the wire.
        assertEquals(0, KemSchema.PRESHARED_HASH.ordinal());
        assertEquals(1, KemSchema.HYBRID_X25519_MLKEM768.ordinal());
        assertEquals(2, KemSchema.HYBRID_X25519_MLKEM1024.ordinal());
        assertEquals(0, Direction.BE_TO_AGENT.ordinal());
        assertEquals(1, Direction.AGENT_TO_BE.ordinal());
    }

    @Test
    void seal_open_roundtrip_be_to_agent() throws Exception {
        byte[] ikm = ikm();
        byte[] plaintext = "hello-agent".getBytes(StandardCharsets.UTF_8);
        SecureEnvelope env = EnvelopeCrypto.seal(ikm, Direction.BE_TO_AGENT, "env-1", "9", plaintext);

        assertEquals(EnvelopeCrypto.WIRE_VERSION, env.getV());
        assertEquals(EnvelopeCrypto.ALG_AES256GCM_HKDF_SHA256, env.getAlg());
        assertEquals(KemSchema.PRESHARED_HASH.name(), env.getKemSchema());
        assertEquals(Direction.BE_TO_AGENT.name(), env.getDir());

        byte[] opened = EnvelopeCrypto.open(ikm, env, Direction.BE_TO_AGENT, "env-1", "9");
        assertArrayEquals(plaintext, opened);
    }

    @Test
    void seal_open_roundtrip_agent_to_be() throws Exception {
        byte[] ikm = ikm();
        byte[] plaintext = "hello-be".getBytes(StandardCharsets.UTF_8);
        SecureEnvelope env = EnvelopeCrypto.seal(ikm, Direction.AGENT_TO_BE, "env-1", "9", plaintext);
        byte[] opened = EnvelopeCrypto.open(ikm, env, Direction.AGENT_TO_BE, "env-1", "9");
        assertArrayEquals(plaintext, opened);
    }

    @Test
    void open_fails_on_wrong_direction() throws Exception {
        byte[] ikm = ikm();
        SecureEnvelope env = EnvelopeCrypto.seal(ikm, Direction.BE_TO_AGENT, "env-1", "9",
                "x".getBytes(StandardCharsets.UTF_8));
        assertThrows(GeneralSecurityException.class,
                () -> EnvelopeCrypto.open(ikm, env, Direction.AGENT_TO_BE, "env-1", "9"));
    }

    @Test
    void open_fails_on_wrong_envId_and_jobKey() throws Exception {
        byte[] ikm = ikm();
        SecureEnvelope env = EnvelopeCrypto.seal(ikm, Direction.BE_TO_AGENT, "env-1", "9",
                "x".getBytes(StandardCharsets.UTF_8));
        assertThrows(GeneralSecurityException.class,
                () -> EnvelopeCrypto.open(ikm, env, Direction.BE_TO_AGENT, "env-OTHER", "9"));
        assertThrows(GeneralSecurityException.class,
                () -> EnvelopeCrypto.open(ikm, env, Direction.BE_TO_AGENT, "env-1", "999"));
    }

    @Test
    void seal_v2_roundtrip_and_stale_replay_rejected() throws Exception {
        byte[] ikm = ikm();
        byte[] plaintext = "stage-bytes".getBytes(StandardCharsets.UTF_8);
        long issued = 1_700_000_000_000L;
        SecureEnvelope env = EnvelopeCrypto.sealV2(
                ikm, Direction.BE_TO_AGENT, "env-1", "oci-build-stage-file", plaintext, issued);
        assertEquals(EnvelopeCrypto.WIRE_VERSION_V2, env.getV());
        assertEquals(EnvelopeCrypto.ALG_AES256GCM_HKDF_SHA384, env.getAlg());
        assertEquals(issued, env.getIssuedAtEpochMs());
        byte[] opened = EnvelopeCrypto.open(
                ikm, env, Direction.BE_TO_AGENT, "env-1", "oci-build-stage-file", 60_000L, issued + 1_000L);
        assertArrayEquals(plaintext, opened);
        assertThrows(GeneralSecurityException.class, () -> EnvelopeCrypto.open(
                ikm, env, Direction.BE_TO_AGENT, "env-1", "oci-build-stage-file", 60_000L, issued + 60_001L));
        assertThrows(GeneralSecurityException.class, () -> EnvelopeCrypto.open(
                ikm, env, Direction.BE_TO_AGENT, "env-1", "other-aad", 60_000L, issued + 1_000L));
    }

    @Test
    void sqikm2_matches_and_sqikm1_still_matches() {
        byte[] ikm = ikm();
        String b64 = Base64.getUrlEncoder().withoutPadding().encodeToString(ikm);
        String v1 = DaemonAuthCredential.fromKemIkm(ikm, "env-1");
        String v2 = DaemonAuthCredential.fromKemIkmV2(ikm, "env-1");
        assertTrue(v1.startsWith("sqikm1."));
        assertTrue(v2.startsWith("sqikm2."));
        assertTrue(DaemonAuthCredential.matchesAny(v1, b64, "env-1"));
        assertTrue(DaemonAuthCredential.matchesAny(v2, b64, "env-1"));
        assertFalse(DaemonAuthCredential.matchesAny(v2, b64, "env-2"));
    }

    @Test
    void mlkem1024_round_trip_derives_matching_ikm() {
        List<HybridKemPrimitive> primitives =
                HybridKemEnrolment.primitivesFor(KemSchema.HYBRID_X25519_MLKEM1024);
        assertEquals(MlKem1024Primitive.NAME, primitives.get(1).name());
        assertEquals(1568, primitives.get(1).publicKeyLength());
        assertEquals(1568, primitives.get(1).ciphertextLength());
        List<KemKeypair> keys = new ArrayList<>();
        for (HybridKemPrimitive primitive : primitives) {
            keys.add(primitive.generateKeypair());
        }
        List<KemEncapsulation> encapsulated = new ArrayList<>();
        List<KemEncapsulation> decapsulated = new ArrayList<>();
        for (int i = 0; i < primitives.size(); i++) {
            KemEncapsulation enc = primitives.get(i).encapsulate(keys.get(i).getPublicKey());
            encapsulated.add(enc);
            byte[] secret = primitives.get(i).decapsulate(enc.getCiphertext(), keys.get(i).getPrivateKey());
            decapsulated.add(KemEncapsulation.builder()
                    .ciphertext(enc.getCiphertext())
                    .sharedSecret(secret)
                    .build());
        }
        byte[] left = HybridKemEnrolment.combineToIkm(
                KemSchema.HYBRID_X25519_MLKEM1024, encapsulated, primitives, "env-1024");
        byte[] right = HybridKemEnrolment.combineToIkm(
                KemSchema.HYBRID_X25519_MLKEM1024, decapsulated, primitives, "env-1024");
        assertEquals(32, left.length);
        assertArrayEquals(left, right);
    }

    @Test
    void open_fails_on_wrong_ikm() throws Exception {
        SecureEnvelope env = EnvelopeCrypto.seal(ikm(), Direction.BE_TO_AGENT, "env-1", "9",
                "x".getBytes(StandardCharsets.UTF_8));
        byte[] wrongIkm = new byte[32];
        assertThrows(GeneralSecurityException.class,
                () -> EnvelopeCrypto.open(wrongIkm, env, Direction.BE_TO_AGENT, "env-1", "9"));
    }

    /** Re-serialises the AAD from scratch to cross-check {@link EnvelopeCrypto#buildAad}. */
    private static byte[] independentAad(int v, int kemOrd, int dirOrd, String envId, String jobKey) {
        byte[] env = envId.getBytes(StandardCharsets.UTF_8);
        byte[] job = jobKey.getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(v);
        out.write(kemOrd);
        out.write(dirOrd);
        writeU32Be(out, env.length);
        out.write(env, 0, env.length);
        writeU32Be(out, job.length);
        out.write(job, 0, job.length);
        return out.toByteArray();
    }

    private static void writeU32Be(ByteArrayOutputStream out, int v) {
        out.write((v >>> 24) & 0xFF);
        out.write((v >>> 16) & 0xFF);
        out.write((v >>> 8) & 0xFF);
        out.write(v & 0xFF);
    }
}
