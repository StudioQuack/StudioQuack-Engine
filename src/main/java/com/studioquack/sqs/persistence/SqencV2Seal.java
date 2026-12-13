package com.studioquack.sqs.persistence;

import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.concurrent.atomic.AtomicReference;

/**
 * AES-256-GCM sealing for sensitive text columns. A value without the {@code sqenc:v2:} prefix is
 * returned unchanged. A prefixed value opens only under the AAD embedded when it was sealed.
 */
public final class SqencV2Seal {

    public static final String PREFIX = "sqenc:v2:";

    private static final int IV_BYTES = 12;
    private static final int TAG_BITS = 128;
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final Base64.Encoder B64 = Base64.getUrlEncoder().withoutPadding();
    private static final Base64.Decoder B64D = Base64.getUrlDecoder();

    private static volatile SecretKey key;
    private static final AtomicReference<Runnable> ON_INSTALLED = new AtomicReference<>();

    private SqencV2Seal() {
    }

    /**
     * Installs the column key. A null or empty input clears it, so rows stay plaintext.
     * Any supplied key is expanded to 32 bytes so the column cipher is AES-256-GCM.
     */
    public static void install(byte[] rawKey) {
        if (rawKey == null || rawKey.length == 0) {
            key = null;
            return;
        }
        byte[] expanded = hkdfSha256(rawKey);
        key = new SecretKeySpec(expanded, "AES");
        Arrays.fill(expanded, (byte) 0);
        Runnable hook = ON_INSTALLED.get();
        if (hook != null) {
            try {
                hook.run();
            } catch (RuntimeException ex) {
                // The key stays installed. Column rewrite failures are logged by the hook.
            }
        }
    }

    /** Registers the callback that runs after a seal key is installed. */
    public static void onInstalled(Runnable hook) {
        ON_INSTALLED.set(hook);
    }

    public static boolean enabled() {
        return key != null;
    }

    /**
     * Seals {@code plain} under {@code aad}. A null value, a missing key, or an already sealed
     * value is returned as-is.
     */
    public static String seal(String plain, String aad) {
        if (plain == null || key == null || plain.startsWith(PREFIX)) {
            return plain;
        }
        String bound = aad == null ? "" : aad;
        try {
            byte[] iv = new byte[IV_BYTES];
            RANDOM.nextBytes(iv);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, key, new GCMParameterSpec(TAG_BITS, iv));
            cipher.updateAAD(bound.getBytes(StandardCharsets.UTF_8));
            byte[] ct = cipher.doFinal(plain.getBytes(StandardCharsets.UTF_8));
            byte[] payload = new byte[iv.length + ct.length];
            System.arraycopy(iv, 0, payload, 0, iv.length);
            System.arraycopy(ct, 0, payload, iv.length, ct.length);
            return PREFIX + B64.encodeToString(bound.getBytes(StandardCharsets.UTF_8))
                    + ":" + B64.encodeToString(payload);
        } catch (Exception ex) {
            throw new IllegalStateException("column seal failed", ex);
        }
    }

    /**
     * Opens a sealed value using the AAD stored beside the ciphertext. An unprefixed value passes
     * through, including rows written before sealing was enabled.
     */
    public static String open(String stored) {
        if (stored == null || !stored.startsWith(PREFIX)) {
            return stored;
        }
        return open(stored, embeddedAad(stored));
    }

    /**
     * Opens {@code stored} only when {@code expectedAad} is the AAD the ciphertext was sealed under.
     * A mismatch fails closed.
     */
    public static String open(String stored, String expectedAad) {
        if (stored == null || !stored.startsWith(PREFIX)) {
            return stored;
        }
        if (key == null) {
            throw new IllegalStateException("sealed column cannot be opened without a key");
        }
        String embedded = embeddedAad(stored);
        String expect = expectedAad == null ? "" : expectedAad;
        if (!expect.equals(embedded)) {
            throw new IllegalStateException("sealed column AAD does not match");
        }
        int split = stored.indexOf(':', PREFIX.length());
        if (split < 0 || split == stored.length() - 1) {
            throw new IllegalStateException("sealed column is malformed");
        }
        try {
            byte[] payload = B64D.decode(stored.substring(split + 1));
            if (payload.length <= IV_BYTES) {
                throw new IllegalStateException("sealed column is malformed");
            }
            byte[] iv = Arrays.copyOfRange(payload, 0, IV_BYTES);
            byte[] ct = Arrays.copyOfRange(payload, IV_BYTES, payload.length);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(TAG_BITS, iv));
            cipher.updateAAD(expect.getBytes(StandardCharsets.UTF_8));
            return new String(cipher.doFinal(ct), StandardCharsets.UTF_8);
        } catch (IllegalStateException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalStateException("sealed column failed to open", ex);
        }
    }

    static String embeddedAad(String stored) {
        if (stored == null || !stored.startsWith(PREFIX)) {
            return "";
        }
        int split = stored.indexOf(':', PREFIX.length());
        if (split < 0) {
            throw new IllegalStateException("sealed column is malformed");
        }
        try {
            return new String(B64D.decode(stored.substring(PREFIX.length(), split)), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException ex) {
            throw new IllegalStateException("sealed column is malformed", ex);
        }
    }

    private static byte[] hkdfSha256(byte[] ikm) {
        try {
            byte[] salt = "sqenc-v2".getBytes(StandardCharsets.UTF_8);
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(salt, "HmacSHA256"));
            byte[] prk = mac.doFinal(ikm);
            byte[] info = "sqenc/v2/aes-256-gcm\u0001".getBytes(StandardCharsets.UTF_8);
            mac.init(new SecretKeySpec(prk, "HmacSHA256"));
            byte[] okm = mac.doFinal(info);
            Arrays.fill(prk, (byte) 0);
            return okm;
        } catch (Exception ex) {
            throw new IllegalStateException("column key derivation failed", ex);
        }
    }
}
