package com.studioquack.sqs.execution.crypto;

import com.studioquack.sqs.secrets.OwnerOnlyFiles;

import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;

/**
 * AES-256-GCM seal for on-disk payloads. The key file is owner-only. Unsealed bytes are refused.
 */
public final class FilePayloadSeal {

    private static final byte[] MAGIC = new byte[]{'S', 'Q', 'E', '1'};
    private static final int IV_BYTES = 12;
    private static final int TAG_BITS = 128;
    private static final SecureRandom RANDOM = new SecureRandom();

    private FilePayloadSeal() {
    }

    public static byte[] seal(Path keyFile, byte[] plain) throws IOException {
        byte[] key = loadOrCreateKey(keyFile);
        byte[] iv = new byte[IV_BYTES];
        RANDOM.nextBytes(iv);
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(key, "AES"), new GCMParameterSpec(TAG_BITS, iv));
            byte[] ct = cipher.doFinal(plain);
            byte[] out = new byte[MAGIC.length + iv.length + ct.length];
            System.arraycopy(MAGIC, 0, out, 0, MAGIC.length);
            System.arraycopy(iv, 0, out, MAGIC.length, iv.length);
            System.arraycopy(ct, 0, out, MAGIC.length + iv.length, ct.length);
            return out;
        } catch (Exception e) {
            throw new IOException("payload seal failed", e);
        }
    }

    public static boolean isSealed(byte[] bytes) {
        return bytes != null && bytes.length >= MAGIC.length + IV_BYTES + 16 && hasMagic(bytes);
    }

    public static boolean isLegacyJsonObject(byte[] bytes) {
        if (bytes == null || bytes.length < 2) {
            return false;
        }
        int start = 0;
        int end = bytes.length - 1;
        while (start <= end && (bytes[start] & 0xFF) <= 0x20) {
            start++;
        }
        while (end >= start && (bytes[end] & 0xFF) <= 0x20) {
            end--;
        }
        return start < end && bytes[start] == '{' && bytes[end] == '}';
    }

    public static byte[] open(Path keyFile, byte[] sealed) throws IOException {
        if (!isSealed(sealed)) {
            throw new IOException("payload is not sealed");
        }
        byte[] key = loadOrCreateKey(keyFile);
        byte[] iv = new byte[IV_BYTES];
        System.arraycopy(sealed, MAGIC.length, iv, 0, IV_BYTES);
        int ctOff = MAGIC.length + IV_BYTES;
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(key, "AES"), new GCMParameterSpec(TAG_BITS, iv));
            return cipher.doFinal(sealed, ctOff, sealed.length - ctOff);
        } catch (Exception e) {
            throw new IOException("payload seal could not be opened", e);
        }
    }

    private static boolean hasMagic(byte[] sealed) {
        for (int i = 0; i < MAGIC.length; i++) {
            if (sealed[i] != MAGIC[i]) {
                return false;
            }
        }
        return true;
    }

    private static byte[] loadOrCreateKey(Path keyFile) throws IOException {
        if (Files.isRegularFile(keyFile)) {
            byte[] existing = Files.readAllBytes(keyFile);
            if (existing.length != 32) {
                throw new IOException("payload seal key has an unexpected length");
            }
            OwnerOnlyFiles.restrictFileToOwner(keyFile);
            return existing;
        }
        byte[] created = new byte[32];
        RANDOM.nextBytes(created);
        OwnerOnlyFiles.writeAtomic(keyFile, created);
        return created;
    }
}
