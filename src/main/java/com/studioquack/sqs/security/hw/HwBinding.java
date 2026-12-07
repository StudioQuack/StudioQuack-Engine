package com.studioquack.sqs.security.hw;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;

/**
 * Binds every attestation field under HMAC-SHA384 so a field outside the MAC
 * cannot be substituted. Raw platform identifiers never enter the MAC.
 */
public final class HwBinding {

    private HwBinding() {
    }

    public static byte[] sha384(byte[] data) {
        try {
            return MessageDigest.getInstance("SHA-384").digest(data == null ? new byte[0] : data);
        } catch (Exception ex) {
            throw new IllegalStateException("SHA-384 unavailable", ex);
        }
    }

    public static byte[] quote(byte[] nonce, String envId, byte[] kemIkm, String daemonJarSha512) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-384");
            md.update(nonce == null ? new byte[0] : nonce);
            md.update(envId == null ? new byte[0] : envId.getBytes(StandardCharsets.UTF_8));
            md.update(sha384(kemIkm));
            md.update(daemonJarSha512 == null ? new byte[0] : daemonJarSha512.getBytes(StandardCharsets.UTF_8));
            return md.digest();
        } catch (Exception ex) {
            throw new IllegalStateException("SHA-384 unavailable", ex);
        }
    }

    /**
     * HMAC-SHA384 over the quote, nonce, trust level, attestation key, fingerprint,
     * PCR digest, environment id, and daemon jar digest.
     */
    public static byte[] proof(byte[] kemIkm, byte[] quote, byte[] nonce, String trustLevel,
                                String akPublicKey, String hwFingerprint, String pcrDigest,
                                String envId, String daemonJarSha512) {
        try {
            Mac mac = Mac.getInstance("HmacSHA384");
            mac.init(new SecretKeySpec(kemIkm == null ? new byte[0] : kemIkm, "HmacSHA384"));
            update(mac, quote);
            update(mac, nonce);
            update(mac, trustLevel);
            update(mac, akPublicKey);
            update(mac, hwFingerprint);
            update(mac, pcrDigest);
            update(mac, envId);
            update(mac, daemonJarSha512);
            return mac.doFinal();
        } catch (Exception ex) {
            throw new IllegalStateException("HMAC-SHA384 unavailable", ex);
        }
    }

    public static byte[] hkdfSha384(byte[] ikm, byte[] salt, String info) {
        try {
            byte[] realSalt = salt == null || salt.length == 0 ? new byte[48] : salt;
            Mac mac = Mac.getInstance("HmacSHA384");
            mac.init(new SecretKeySpec(realSalt, "HmacSHA384"));
            byte[] prk = mac.doFinal(ikm == null ? new byte[0] : ikm);
            mac.init(new SecretKeySpec(prk, "HmacSHA384"));
            mac.update(info == null ? new byte[0] : info.getBytes(StandardCharsets.UTF_8));
            mac.update((byte) 0x01);
            return mac.doFinal();
        } catch (Exception ex) {
            throw new IllegalStateException("HKDF-SHA384 unavailable", ex);
        }
    }

    public static String akSha384(byte[] osKeystoreSecret) {
        byte[] ak = hkdfSha384(osKeystoreSecret, "sq-hw-ak".getBytes(StandardCharsets.UTF_8), "sq-hw-ak-v1");
        try {
            return hex(sha384(ak));
        } finally {
            Arrays.fill(ak, (byte) 0);
        }
    }

    public static String hex(byte[] raw) {
        StringBuilder out = new StringBuilder(raw.length * 2);
        for (byte value : raw) {
            out.append(Character.forDigit((value >> 4) & 0xF, 16));
            out.append(Character.forDigit(value & 0xF, 16));
        }
        return out.toString();
    }

    public static boolean equal(byte[] a, byte[] b) {
        return a != null && b != null && MessageDigest.isEqual(a, b);
    }

    private static void update(Mac mac, byte[] raw) {
        byte[] data = raw == null ? new byte[0] : raw;
        mac.update((byte) (data.length >>> 24));
        mac.update((byte) (data.length >>> 16));
        mac.update((byte) (data.length >>> 8));
        mac.update((byte) data.length);
        mac.update(data);
    }

    private static void update(Mac mac, String value) {
        update(mac, value == null ? new byte[0] : value.getBytes(StandardCharsets.UTF_8));
    }
}
