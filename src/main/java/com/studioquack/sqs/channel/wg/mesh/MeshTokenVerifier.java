package com.studioquack.sqs.channel.wg.mesh;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.bouncycastle.crypto.params.Ed25519PublicKeyParameters;
import org.bouncycastle.crypto.params.MLDSAPublicKeyParameters;
import org.bouncycastle.crypto.signers.Ed25519Signer;
import org.bouncycastle.crypto.signers.MLDSASigner;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.Base64;
import java.util.Optional;

/**
 * Verifies a backend-signed MESH TOKEN presented by a peer daemon and returns the caller's identity. Checks,
 * in order: exactly three segments; {@code alg=EdDSA}; the expected issuer; a non-blank {@code sub}; a held
 * verification key; a valid Ed25519 signature under that key; and {@code exp} not more than
 * {@value #EXPIRY_LEEWAY_SECONDS}s in the past.
 */
public class MeshTokenVerifier {

    /**
     * The only issuer whose tokens are accepted (the control plane's mesh signing identity).
     */
    public static final String ISSUER = "sq-backend";
    /**
     * The only JOSE algorithm accepted.
     */
    public static final String ALGORITHM = "EdDSA";
    /**
     * Required JOSE header token type distinguishing mesh tokens from any other signed JWT.
     */
    public static final String TOKEN_TYPE = "SQMT";
    /**
     * Hybrid algorithm. Both signatures are required.
     */
    public static final String ALGORITHM_V2 = "Ed25519+ML-DSA-65";
    /**
     * Hybrid mesh token. Four segments: header, payload, Ed25519 signature, ML-DSA-65 signature.
     */
    public static final String TOKEN_TYPE_V2 = "SQMT2";
    /**
     * Clock-skew leeway applied to {@code exp} (seconds).
     */
    public static final long EXPIRY_LEEWAY_SECONDS = 60L;

    /**
     * Why a token was rejected — the only detail that may leave this class.
     */
    public enum Failure {
        NONE,
        /**
         * Not three non-empty base64url segments, or unparseable header/payload JSON.
         */
        MALFORMED,
        /**
         * {@code alg} is not {@code EdDSA}.
         */
        WRONG_ALGORITHM,
        /**
         * This daemon holds no mesh verification key (a no-signing backend).
         */
        NO_VERIFICATION_KEY,
        /**
         * {@code iss} is not the control plane.
         */
        WRONG_ISSUER,
        /**
         * The Ed25519 signature does not verify under the held key (forged or tampered).
         */
        BAD_SIGNATURE,
        /**
         * {@code exp} (plus leeway) is in the past.
         */
        EXPIRED,
        /**
         * A classical three-segment token was presented while hybrid tokens are required.
         */
        CLASSICAL_TOKEN
    }

    /**
     * The verification outcome. {@link #callerEnvId()} is set only when {@link #ok()}.
     */
    public record Verification(String callerEnvId, Failure failure, Long expiresAtEpochSeconds,
                               String ownerId, String certThumbprint, String certThumbprintSha384) {
        public boolean ok() {
            return failure == Failure.NONE && callerEnvId != null;
        }

        static Verification rejected(Failure failure, Long exp) {
            return new Verification(null, failure, exp, null, null, null);
        }
    }

    private final MeshIdentity identity;
    private final Clock clock;
    private final boolean requirePqToken;
    private final ObjectMapper mapper = new ObjectMapper();

    public MeshTokenVerifier(MeshIdentity identity) {
        this(identity, Clock.systemUTC(), false);
    }

    public MeshTokenVerifier(MeshIdentity identity, Clock clock) {
        this(identity, clock, false);
    }

    /**
     * @param requirePqToken when true, a classical token is rejected and an SQMT2 token must carry cnf.x5t#S384
     */
    public MeshTokenVerifier(MeshIdentity identity, Clock clock, boolean requirePqToken) {
        this.identity = identity;
        this.clock = clock;
        this.requirePqToken = requirePqToken;
    }

    /**
     * Verifies {@code bearerToken} and returns the caller's environment id (the {@code sub} claim). Empty on ANY
     * failure — absent key, malformed, forged, wrong issuer, expired.
     */
    public Optional<String> verify(String bearerToken) {
        Verification v = verifyDetailed(bearerToken);
        return v.ok() ? Optional.of(v.callerEnvId()) : Optional.empty();
    }

    /**
     * As {@link #verify(String)} but with the failure category, for distinguishable denials.
     */
    public Verification verifyDetailed(String bearerToken) {
        if (bearerToken == null || bearerToken.isBlank()) {
            return Verification.rejected(Failure.MALFORMED, null);
        }
        String[] seg = bearerToken.trim().split("\\.", -1);
        boolean hybrid = seg.length == 4;
        boolean classical = seg.length == 3;
        if ((!hybrid && !classical) || emptySegment(seg)) {
            return Verification.rejected(Failure.MALFORMED, null);
        }
        JsonNode header = parseJsonSegment(seg[0]);
        if (header == null) {
            return Verification.rejected(Failure.MALFORMED, null);
        }
        String alg = header.path("alg").asText(null);
        String typ = header.path("typ").asText(null);
        if (hybrid) {
            if (!ALGORITHM_V2.equals(alg)) {
                return Verification.rejected(Failure.WRONG_ALGORITHM, null);
            }
            if (!TOKEN_TYPE_V2.equals(typ)) {
                return Verification.rejected(Failure.MALFORMED, null);
            }
        } else {
            if (!ALGORITHM.equals(alg)) {
                return Verification.rejected(Failure.WRONG_ALGORITHM, null);
            }
            if (!TOKEN_TYPE.equals(typ)) {
                return Verification.rejected(Failure.MALFORMED, null);
            }
            if (requirePqToken) {
                return Verification.rejected(Failure.CLASSICAL_TOKEN, null);
            }
        }
        JsonNode payload = parseJsonSegment(seg[1]);
        if (payload == null) {
            return Verification.rejected(Failure.MALFORMED, null);
        }
        Long exp = payload.hasNonNull("exp") && payload.get("exp").isIntegralNumber()
                ? payload.get("exp").longValue() : null;
        if (!ISSUER.equals(payload.path("iss").asText(null))) {
            return Verification.rejected(Failure.WRONG_ISSUER, exp);
        }
        String sub = payload.path("sub").asText(null);
        if (sub == null || sub.isBlank() || exp == null) {
            return Verification.rejected(Failure.MALFORMED, exp);
        }
        String ownerId = ownerClaim(payload);
        if (ownerId == OWNER_MALFORMED) {
            return Verification.rejected(Failure.MALFORMED, exp);
        }
        String certThumbprint;
        String certThumbprintSha384;
        try {
            String[] thumbs = thumbprintClaims(payload, hybrid, hybrid && requirePqToken);
            certThumbprint = thumbs[0];
            certThumbprintSha384 = thumbs[1];
        } catch (IllegalArgumentException malformed) {
            return Verification.rejected(Failure.MALFORMED, exp);
        }
        Ed25519PublicKeyParameters key = identity.verificationKey().orElse(null);
        if (key == null) {
            return Verification.rejected(Failure.NO_VERIFICATION_KEY, exp);
        }
        String signed = seg[0] + "." + seg[1];
        if (!signatureValid(key, signed, seg[2])) {
            return Verification.rejected(Failure.BAD_SIGNATURE, exp);
        }
        if (hybrid) {
            MLDSAPublicKeyParameters pq = identity.verificationKeyPq().orElse(null);
            if (pq == null) {
                return Verification.rejected(Failure.NO_VERIFICATION_KEY, exp);
            }
            if (!mlDsaValid(pq, signed, seg[3])) {
                return Verification.rejected(Failure.BAD_SIGNATURE, exp);
            }
        }
        long now = clock.instant().getEpochSecond();
        if (now > exp + EXPIRY_LEEWAY_SECONDS) {
            return Verification.rejected(Failure.EXPIRED, exp);
        }
        return new Verification(sub, Failure.NONE, exp, ownerId, certThumbprint, certThumbprintSha384);
    }

    private static boolean emptySegment(String[] seg) {
        for (String part : seg) {
            if (part == null || part.isEmpty()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Sentinel so a non-text {@code own} is distinct from an absent claim.
     */
    private static final String OWNER_MALFORMED = "\u0000";

    /**
     * {@code own} when it is a non-blank string. Absent or blank yields null. A non-text value is malformed.
     */
    private static String ownerClaim(JsonNode payload) {
        if (payload == null || !payload.has("own") || payload.get("own").isNull()) {
            return null;
        }
        JsonNode own = payload.get("own");
        if (!own.isTextual()) {
            return OWNER_MALFORMED;
        }
        String value = own.asText();
        return value == null || value.isBlank() ? null : value;
    }

    /**
     * {@code cnf.x5t#S256} when {@code cnf} is present. Absent {@code cnf} yields null. A present
     * {@code cnf} without a non-blank thumbprint string is malformed.
     */
    /**
     * Returns {@code [sha256, sha384]}. A classical token requires {@code x5t#S256} when {@code cnf}
     * is present. A hybrid token requires {@code x5t#S384} when {@code cnf} is present, and also
     * when {@code requireHybridCnf} is set and {@code cnf} is absent.
     */
    private static String[] thumbprintClaims(JsonNode payload, boolean hybrid, boolean requireHybridCnf) {
        if (payload == null || !payload.has("cnf") || payload.get("cnf").isNull()) {
            if (requireHybridCnf) {
                throw new IllegalArgumentException("cnf");
            }
            return new String[]{null, null};
        }
        JsonNode cnf = payload.get("cnf");
        if (!cnf.isObject()) {
            throw new IllegalArgumentException("cnf");
        }
        String sha256 = textual(cnf.get("x5t#S256"));
        String sha384 = textual(cnf.get("x5t#S384"));
        if (!hybrid && (sha256 == null)) {
            throw new IllegalArgumentException("cnf");
        }
        if (hybrid && sha384 == null) {
            throw new IllegalArgumentException("cnf");
        }
        return new String[]{sha256, sha384};
    }

    private static String textual(JsonNode node) {
        if (node == null || node.isNull()) {
            return null;
        }
        if (!node.isTextual() || node.asText().isBlank()) {
            throw new IllegalArgumentException("cnf");
        }
        return node.asText().trim();
    }

    /**
     * Base64url-decodes and JSON-parses one segment; {@code null} on any defect.
     */
    private JsonNode parseJsonSegment(String segment) {
        try {
            return mapper.readTree(Base64.getUrlDecoder().decode(segment));
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * Ed25519 over the ASCII bytes of {@code <headerB64>.<payloadB64>} — the signed content.
     */
    private static boolean signatureValid(Ed25519PublicKeyParameters key, String signedContent,
                                          String signatureSegment) {
        try {
            byte[] signature = Base64.getUrlDecoder().decode(signatureSegment);
            Ed25519Signer verifier = new Ed25519Signer();
            verifier.init(false, key);
            byte[] message = signedContent.getBytes(StandardCharsets.US_ASCII);
            verifier.update(message, 0, message.length);
            return verifier.verifySignature(signature);
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * ML-DSA-65 over the same ASCII signing input as the Ed25519 signature. Either failure rejects.
     */
    private static boolean mlDsaValid(MLDSAPublicKeyParameters key, String signedContent,
                                      String signatureSegment) {
        try {
            byte[] signature = Base64.getUrlDecoder().decode(signatureSegment);
            MLDSASigner verifier = new MLDSASigner();
            verifier.init(false, key);
            byte[] message = signedContent.getBytes(StandardCharsets.US_ASCII);
            verifier.update(message, 0, message.length);
            return verifier.verifySignature(signature);
        } catch (Exception e) {
            return false;
        }
    }
}
