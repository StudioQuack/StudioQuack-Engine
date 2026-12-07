package com.studioquack.sqs.channel;

import org.bouncycastle.pkcs.PKCS10CertificationRequest;
import org.bouncycastle.pkcs.jcajce.JcaPKCS10CertificationRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MtlsIdentityPqTest {

    @AfterEach
    void clearFlag() {
        System.clearProperty("sqs.pki.pq-enabled");
    }

    @Test
    void pqFlag_mintsMlDsa65_andReloadsTheSameKey() throws Exception {
        Path dir = Files.createTempDirectory("sqs-mtls-pq");
        System.setProperty("sqs.pki.pq-enabled", "true");
        MtlsIdentity created = MtlsIdentity.loadOrCreate(dir);
        assertEquals("ML-DSA-65", created.identityPrivateKey().getAlgorithm());
        String csrPem = created.pkcs10CsrPem("env-pq");
        byte[] der = Base64.getMimeDecoder().decode(
                csrPem.replaceAll("-----[A-Z ]+-----", "").replaceAll("\\s", ""));
        assertTrue(new JcaPKCS10CertificationRequest(new PKCS10CertificationRequest(der))
                .getPublicKey().getAlgorithm().contains("ML-DSA"));
        assertEquals(created.csrPublicKeyPem(), MtlsIdentity.loadOrCreate(dir).csrPublicKeyPem());
    }

    @Test
    void defaultFlag_mintsMlDsa65() throws Exception {
        System.clearProperty("sqs.pki.pq-enabled");
        Path dir = Files.createTempDirectory("sqs-mtls-pq-default");
        MtlsIdentity created = MtlsIdentity.loadOrCreate(dir);
        assertEquals("ML-DSA-65", created.identityPrivateKey().getAlgorithm());
    }

    @Test
    void existingRsaKeyFile_stillLoads() throws Exception {
        System.setProperty("sqs.pki.pq-enabled", "true");
        Path dir = Files.createTempDirectory("sqs-mtls-rsa-file");
        Path mtls = dir.resolve("mtls");
        Files.createDirectories(mtls);
        KeyPairGenerator gen = KeyPairGenerator.getInstance("RSA");
        gen.initialize(2048);
        KeyPair kp = gen.generateKeyPair();
        String pem = "-----BEGIN PRIVATE KEY-----\n"
                + Base64.getMimeEncoder(64, new byte[]{'\n'}).encodeToString(kp.getPrivate().getEncoded())
                + "\n-----END PRIVATE KEY-----\n";
        Files.writeString(mtls.resolve("identity.key"), pem, StandardCharsets.US_ASCII);
        MtlsIdentity loaded = MtlsIdentity.loadOrCreate(dir);
        assertTrue(loaded.identityPrivateKey().getAlgorithm().contains("RSA"));
        assertEquals(kp.getPublic(), loaded.identityPrivateKey() == null
                ? null : java.security.KeyFactory.getInstance("RSA").generatePublic(
                new java.security.spec.RSAPublicKeySpec(
                        ((java.security.interfaces.RSAPrivateCrtKey) loaded.identityPrivateKey()).getModulus(),
                        ((java.security.interfaces.RSAPrivateCrtKey) loaded.identityPrivateKey()).getPublicExponent())));
    }
}
