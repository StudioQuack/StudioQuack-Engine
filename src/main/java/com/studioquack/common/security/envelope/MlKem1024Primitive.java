package com.studioquack.common.security.envelope;

import org.bouncycastle.crypto.AsymmetricCipherKeyPair;
import org.bouncycastle.crypto.SecretWithEncapsulation;
import org.bouncycastle.crypto.generators.MLKEMKeyPairGenerator;
import org.bouncycastle.crypto.kems.MLKEMExtractor;
import org.bouncycastle.crypto.kems.MLKEMGenerator;
import org.bouncycastle.crypto.params.MLKEMKeyGenerationParameters;
import org.bouncycastle.crypto.params.MLKEMParameters;
import org.bouncycastle.crypto.params.MLKEMPrivateKeyParameters;
import org.bouncycastle.crypto.params.MLKEMPublicKeyParameters;

import java.security.SecureRandom;

/**
 * ML-KEM-1024 half of the hybrid KEM.
 * A public key or ciphertext of the wrong length is refused.
 */
public final class MlKem1024Primitive implements HybridKemPrimitive {

    /** Stable wire identifier. */
    public static final String NAME = "ML-KEM-1024";

    /** ML-KEM-1024 public key length in bytes. */
    public static final int PUBLIC_KEY_LEN = 1568;

    /** ML-KEM-1024 ciphertext length in bytes. */
    public static final int CIPHERTEXT_LEN = 1568;

    private static final SecureRandom RANDOM = new SecureRandom();

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public int publicKeyLength() {
        return PUBLIC_KEY_LEN;
    }

    @Override
    public int ciphertextLength() {
        return CIPHERTEXT_LEN;
    }

    @Override
    public KemKeypair generateKeypair() {
        try {
            MLKEMKeyPairGenerator gen = new MLKEMKeyPairGenerator();
            gen.init(new MLKEMKeyGenerationParameters(RANDOM, MLKEMParameters.ml_kem_1024));
            AsymmetricCipherKeyPair raw = gen.generateKeyPair();
            byte[] pub = ((MLKEMPublicKeyParameters) raw.getPublic()).getEncoded();
            byte[] priv = ((MLKEMPrivateKeyParameters) raw.getPrivate()).getEncoded();
            return new KemKeypair(pub, priv);
        } catch (Exception ex) {
            throw new KemException(NAME, "keypair generation failed", ex);
        }
    }

    @Override
    public KemEncapsulation encapsulate(byte[] peerPublicKey) {
        if (peerPublicKey == null || peerPublicKey.length != PUBLIC_KEY_LEN) {
            throw new KemException(NAME,
                    "peer public key has wrong length " +
                            (peerPublicKey == null ? "null" : String.valueOf(peerPublicKey.length)),
                    null);
        }
        try {
            MLKEMPublicKeyParameters pub = new MLKEMPublicKeyParameters(MLKEMParameters.ml_kem_1024, peerPublicKey);
            MLKEMGenerator gen = new MLKEMGenerator(RANDOM);
            SecretWithEncapsulation packed = gen.generateEncapsulated(pub);
            byte[] secret = packed.getSecret();
            byte[] ciphertext = packed.getEncapsulation();
            return KemEncapsulation.builder()
                    .ciphertext(ciphertext.clone())
                    .sharedSecret(secret.clone())
                    .build();
        } catch (Exception ex) {
            throw new KemException(NAME, "encapsulation failed", ex);
        }
    }

    @Override
    public byte[] decapsulate(byte[] ciphertext, byte[] privateKey) {
        if (ciphertext == null || ciphertext.length != CIPHERTEXT_LEN) {
            throw new KemException(NAME,
                    "ciphertext has wrong length " +
                            (ciphertext == null ? "null" : String.valueOf(ciphertext.length)),
                    null);
        }
        if (privateKey == null) {
            throw new KemException(NAME, "private key must not be null", null);
        }
        try {
            MLKEMPrivateKeyParameters priv =
                    new MLKEMPrivateKeyParameters(MLKEMParameters.ml_kem_1024, privateKey);
            MLKEMExtractor extractor = new MLKEMExtractor(priv);
            return extractor.extractSecret(ciphertext);
        } catch (Exception ex) {
            throw new KemException(NAME, "decapsulation failed", ex);
        }
    }
}
