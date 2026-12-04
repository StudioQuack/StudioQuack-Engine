package com.studioquack.sqs.release;

import lombok.extern.slf4j.Slf4j;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.MessageDigest;
import java.security.Provider;
import java.security.PublicKey;
import java.security.Signature;
import java.security.SignatureException;
import java.security.spec.X509EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

/**
 * Checks a release manifest downloaded from the control plane {@code /releases/**} tree.
 * The trust root is the public key compiled into this binary, never one fetched from the origin
 * that serves the artefact: a compromised origin can serve a matching tarball and digest, but it
 * cannot sign the manifest that carries the digest.
 */
@Slf4j
@Component
public class ReleaseSignatureVerifier {

    static final String DOMAIN = "SQ-RELEASE-MANIFEST-V3\n";
    static final String KEY_ID = "sq-rel-2026-v3";
    private static final int MAX_V3_CHARS = 262144;

    /**
     * Base64 X.509 SubjectPublicKeyInfo of the current release key only.
     * The previous key is disclosed and must not be listed here.
     */
    static final String PINNED_ED25519_SPKI = "MCowBQYDK2VwAyEAFlcGLgDzkqL9aaiBi6FZw1T3UdswnliXSZqZK9ytp4s=";
    static final String PINNED_MLDSA87_SPKI = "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";
    static final String PINNED_SLHDSA192S_SPKI = "MEAwCwYJYIZIAWUDBAMWAzEA+07lTU+fzidEwaJU5hEiLY60/61Q4I76cM7t7uPykr7FPyUkhE+oUEoEljh9MGGq";

    static final List<String> PINNED_KEYS = List.of(PINNED_ED25519_SPKI);

    private final List<PublicKey> keys;
    private final PublicKey mldsa87;
    private final PublicKey slhdsa192s;
    private final boolean required;

    @Autowired
    public ReleaseSignatureVerifier(@Value("${sqs.release.signing.required:true}") boolean required) {
        this(PINNED_KEYS, required);
    }

    public ReleaseSignatureVerifier(List<String> base64Keys, boolean required) {
        this(base64Keys, PINNED_MLDSA87_SPKI, PINNED_SLHDSA192S_SPKI, required);
    }

    /** Test factory: Ed25519 keys plus the two post-quantum SPKIs, still fail-closed when required. */
    public ReleaseSignatureVerifier(List<String> ed25519Keys, String mldsa87Spki, String slhdsa192sSpki,
                                    boolean required) {
        this.keys = decodeEd25519(ed25519Keys);
        this.mldsa87 = decodeOne("ML-DSA-87", null, mldsa87Spki);
        this.slhdsa192s = decodeOne("SLH-DSA-SHA2-192S", slhProvider(), slhdsa192sSpki);
        this.required = required;
    }

    /** No pinned Ed25519 key, not required: what a caller without the bean (tests) gets. */
    public static ReleaseSignatureVerifier transitional() {
        return new ReleaseSignatureVerifier(List.of(), false);
    }

    /**
     * @param what           short label for logs/errors, e.g. {@code "node-library manifest"}
     * @param manifest       the exact bytes that were downloaded
     * @param signatureFile  the {@code .sig.v2} body, or {@code null} when the origin serves none
     * @throws ReleaseSignatureException when the manifest must not be used
     */
    public void verify(String what, byte[] manifest, byte[] signatureFile) {
        if (signatureFile == null) {
            if (required) {
                throw new ReleaseSignatureException(what + " is unsigned and sqs.release.signing.required=true");
            }
            log.warn("release-signing: {} is unsigned — accepted while signing is not required", what);
            return;
        }
        if (keys.isEmpty()) {
            if (required) {
                throw new ReleaseSignatureException(what + ": this build pins no release key");
            }
            log.warn("release-signing: {} carries a signature but this build pins no release key — not verified", what);
            return;
        }
        byte[] sig;
        try {
            sig = Base64.getMimeDecoder().decode(new String(signatureFile, StandardCharsets.US_ASCII).trim());
        } catch (IllegalArgumentException e) {
            throw new ReleaseSignatureException(what + ": signature file is not base64");
        }
        for (PublicKey key : keys) {
            if (verifiesEd25519(key, manifest, sig)) {
                return;
            }
        }
        throw new ReleaseSignatureException(what + ": signature does not verify against the pinned release key");
    }

    /**
     * Fail closed unless SHA-512 and all three signatures match. A local provider verifies
     * SLH-DSA-SHA2-192s and is not installed into the process-wide provider list.
     */
    public void verifyV3(String what, byte[] manifest, byte[] sigV3Json) {
        if (sigV3Json == null) {
            throw new ReleaseSignatureException(what + " has no .sig.v3");
        }
        if (manifest == null) {
            throw new ReleaseSignatureException(what + ": manifest is missing");
        }
        String json = new String(sigV3Json, StandardCharsets.US_ASCII).trim();
        if (json.length() > MAX_V3_CHARS) {
            throw new ReleaseSignatureException(what + ": .sig.v3 exceeds size cap");
        }
        if (version(json) != 3) {
            throw new ReleaseSignatureException(what + ": .sig.v3 version is not 3");
        }
        if (!KEY_ID.equals(field(json, "keyId"))) {
            throw new ReleaseSignatureException(what + ": .sig.v3 key id is not accepted");
        }
        String digest = field(json, "manifestSha512");
        if (digest == null || !digest.matches("[0-9a-fA-F]{128}")) {
            throw new ReleaseSignatureException(what + ": manifestSha512 is missing or malformed");
        }
        String actual;
        try {
            actual = hex(MessageDigest.getInstance("SHA-512").digest(manifest));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("SHA-512 unavailable", e);
        }
        if (!MessageDigest.isEqual(actual.getBytes(StandardCharsets.US_ASCII),
                digest.toLowerCase().getBytes(StandardCharsets.US_ASCII))) {
            throw new ReleaseSignatureException(what + ": manifestSha512 does not match");
        }
        if (keys.isEmpty() || mldsa87 == null || slhdsa192s == null) {
            throw new ReleaseSignatureException(what + ": this build pins no release key");
        }
        byte[] message = domainMessage(manifest);
        Provider bc = slhProvider();
        if (!verifySig("Ed25519", null, keys, message, field(json, "ed25519"))) {
            throw new ReleaseSignatureException(what + ": ed25519 signature does not verify");
        }
        if (!verifySig("ML-DSA-87", null, List.of(mldsa87), message, field(json, "mldsa87"))) {
            throw new ReleaseSignatureException(what + ": mldsa87 signature does not verify");
        }
        if (!verifySig("SLH-DSA-SHA2-192S", bc, List.of(slhdsa192s), message, field(json, "slhdsa192s"))) {
            throw new ReleaseSignatureException(what + ": slhdsa192s signature does not verify");
        }
    }

    /**
     * Prefer {@code .sig.v3}. When it is absent, {@code requireV3} refuses the manifest;
     * otherwise the transitional {@code .sig.v2} check still applies.
     */
    public void verifyBest(String what, byte[] manifest, byte[] sigV3OrNull, byte[] sigV2OrNull, boolean requireV3) {
        if (!required && keys.isEmpty()) {
            log.warn("release-signing: {} — this build pins no release key and signing is not required", what);
            return;
        }
        if (sigV3OrNull != null) {
            verifyV3(what, manifest, sigV3OrNull);
            return;
        }
        if (requireV3 && required) {
            throw new ReleaseSignatureException(what + " has no .sig.v3 and sqs.release.signing.require-v3=true");
        }
        verify(what, manifest, sigV2OrNull);
    }

    private static boolean verifiesEd25519(PublicKey key, byte[] data, byte[] sig) {
        try {
            Signature s = Signature.getInstance("Ed25519");
            s.initVerify(key);
            s.update(data);
            return s.verify(sig);
        } catch (SignatureException e) {
            return false;
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Ed25519 unavailable in this JRE", e);
        }
    }

    private static boolean verifySig(String jca, Provider provider, List<PublicKey> candidates,
                                     byte[] message, String b64) {
        if (b64 == null || b64.isBlank() || candidates == null || candidates.isEmpty()) {
            return false;
        }
        byte[] sig;
        try {
            sig = Base64.getDecoder().decode(b64);
        } catch (IllegalArgumentException e) {
            return false;
        }
        for (PublicKey key : candidates) {
            try {
                Signature s = provider == null ? Signature.getInstance(jca) : Signature.getInstance(jca, provider);
                s.initVerify(key);
                s.update(message);
                if (s.verify(sig)) {
                    return true;
                }
            } catch (SignatureException e) {
                return false;
            } catch (GeneralSecurityException e) {
                throw new IllegalStateException(jca + " unavailable", e);
            }
        }
        return false;
    }

    static byte[] domainMessage(byte[] manifest) {
        byte[] prefix = DOMAIN.getBytes(StandardCharsets.US_ASCII);
        byte[] out = new byte[prefix.length + manifest.length];
        System.arraycopy(prefix, 0, out, 0, prefix.length);
        System.arraycopy(manifest, 0, out, prefix.length, manifest.length);
        return out;
    }

    private static Provider slhProvider() {
        return new BouncyCastleProvider();
    }

    private static int version(String json) {
        int key = json.indexOf("\"version\"");
        if (key < 0) {
            return -1;
        }
        int colon = json.indexOf(':', key + 9);
        if (colon < 0) {
            return -1;
        }
        int i = colon + 1;
        while (i < json.length() && Character.isWhitespace(json.charAt(i))) {
            i++;
        }
        int end = i;
        while (end < json.length() && Character.isDigit(json.charAt(end))) {
            end++;
        }
        if (end == i) {
            return -1;
        }
        return Integer.parseInt(json.substring(i, end));
    }

    static String field(String json, String name) {
        String needle = "\"" + name + "\"";
        int from = 0;
        while (from < json.length()) {
            int at = json.indexOf(needle, from);
            if (at < 0) {
                return null;
            }
            int colon = json.indexOf(':', at + needle.length());
            if (colon < 0) {
                return null;
            }
            int i = colon + 1;
            while (i < json.length() && Character.isWhitespace(json.charAt(i))) {
                i++;
            }
            if (i >= json.length() || json.charAt(i) != '"') {
                from = at + needle.length();
                continue;
            }
            StringBuilder value = new StringBuilder();
            for (int k = i + 1; k < json.length(); k++) {
                char c = json.charAt(k);
                if (c == '\\') {
                    return null;
                }
                if (c == '"') {
                    return value.toString();
                }
                value.append(c);
            }
            return null;
        }
        return null;
    }

    private static String hex(byte[] raw) {
        StringBuilder sb = new StringBuilder(raw.length * 2);
        for (byte b : raw) {
            sb.append(Character.forDigit((b >> 4) & 0xF, 16));
            sb.append(Character.forDigit(b & 0xF, 16));
        }
        return sb.toString();
    }

    private static List<PublicKey> decodeEd25519(List<String> base64Keys) {
        List<PublicKey> out = new ArrayList<>();
        try {
            KeyFactory kf = KeyFactory.getInstance("Ed25519");
            for (String b64 : base64Keys) {
                out.add(kf.generatePublic(new X509EncodedKeySpec(Base64.getDecoder().decode(b64.trim()))));
            }
        } catch (GeneralSecurityException | IllegalArgumentException e) {
            throw new IllegalStateException("Pinned release key is not a valid Ed25519 SubjectPublicKeyInfo", e);
        }
        return List.copyOf(out);
    }

    private static PublicKey decodeOne(String jca, Provider provider, String b64) {
        if (b64 == null || b64.isBlank()) {
            return null;
        }
        try {
            KeyFactory kf = provider == null ? KeyFactory.getInstance(jca) : KeyFactory.getInstance(jca, provider);
            return kf.generatePublic(new X509EncodedKeySpec(Base64.getDecoder().decode(b64.trim())));
        } catch (GeneralSecurityException | IllegalArgumentException e) {
            throw new IllegalStateException("Pinned release key is not a valid " + jca + " SubjectPublicKeyInfo", e);
        }
    }
}
