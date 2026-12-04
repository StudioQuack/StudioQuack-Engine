package com.studioquack.common.security.envelope;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Base64;

/**
 * Wegman-Carter authenticator. Each tag consumes 32 pad bytes.
 * Command tokens start with {@code sqcmd3.} and credentials start with {@code sqikm3.}.
 */
public final class WegmanCarterOtpAuthenticator implements IChannelAuthenticator {

    public static final String COMMAND_PREFIX = "sqcmd3.";

    public static final String CREDENTIAL_PREFIX = "sqikm3.";

    public static final String ALG = "WC-OTP-128";

    public static final int PAD_BYTES = 32;

    private static final String CREDENTIAL_INFO = "studioquack.daemon-auth.v3|";

    private final OtpWegmanCarterChannelCipher.PadReader pad;
    private final OtpWegmanCarterChannelCipher.OffsetCursor cursor;
    private final OtpWegmanCarterChannelCipher.ReplayGuard replay;

    public WegmanCarterOtpAuthenticator(OtpWegmanCarterChannelCipher.PadReader pad,
                                        OtpWegmanCarterChannelCipher.OffsetCursor cursor,
                                        OtpWegmanCarterChannelCipher.ReplayGuard replay) {
        if (pad == null || cursor == null || replay == null) {
            throw new IllegalArgumentException("pad, cursor, and replay guard are required");
        }
        this.pad = pad;
        this.cursor = cursor;
        this.replay = replay;
    }

    @Override
    public String algorithm() {
        return ALG;
    }

    @Override
    public String authenticate(byte[] message) {
        return token(COMMAND_PREFIX, message, pad, cursor);
    }

    @Override
    public boolean verify(byte[] message, String token) {
        return verifyToken(COMMAND_PREFIX, message, token, pad, replay);
    }

    public static String macCommand(OtpWegmanCarterChannelCipher.PadReader pad,
                                    OtpWegmanCarterChannelCipher.OffsetCursor cursor,
                                    String envId, String commandId, String type,
                                    String issuedAt, String payload) {
        return token(COMMAND_PREFIX, commandMessage(envId, commandId, type, issuedAt, payload), pad, cursor);
    }

    public static boolean verifyCommand(OtpWegmanCarterChannelCipher.PadReader pad,
                                        OtpWegmanCarterChannelCipher.ReplayGuard replay,
                                        String envId, String commandId, String type,
                                        String issuedAt, String payload, String token) {
        return verifyToken(COMMAND_PREFIX,
                commandMessage(envId, commandId, type, issuedAt, payload), token, pad, replay);
    }

    public static String fromPad(OtpWegmanCarterChannelCipher.PadReader pad,
                                 OtpWegmanCarterChannelCipher.OffsetCursor cursor,
                                 String envId) {
        if (envId == null || envId.isBlank()) {
            throw new IllegalArgumentException("envId");
        }
        byte[] message = (CREDENTIAL_INFO + envId).getBytes(StandardCharsets.UTF_8);
        try {
            return token(CREDENTIAL_PREFIX, message, pad, cursor);
        } finally {
            Arrays.fill(message, (byte) 0);
        }
    }

    public static boolean matchesCredential(OtpWegmanCarterChannelCipher.PadReader pad,
                                            OtpWegmanCarterChannelCipher.ReplayGuard replay,
                                            String envId, String token) {
        if (envId == null || envId.isBlank() || token == null || !token.startsWith(CREDENTIAL_PREFIX)) {
            return false;
        }
        byte[] message = (CREDENTIAL_INFO + envId).getBytes(StandardCharsets.UTF_8);
        try {
            return verifyToken(CREDENTIAL_PREFIX, message, token, pad, replay);
        } finally {
            Arrays.fill(message, (byte) 0);
        }
    }

    private static String token(String prefix, byte[] message,
                                OtpWegmanCarterChannelCipher.PadReader pad,
                                OtpWegmanCarterChannelCipher.OffsetCursor cursor) {
        if (message == null) {
            throw new IllegalArgumentException("message");
        }
        long offset = cursor.reserve(PAD_BYTES);
        if (offset < 0) {
            throw new IllegalStateException("otp pad exhausted");
        }
        byte[] material = pad.read(offset, PAD_BYTES);
        try {
            byte[] tag = tag(material, message);
            try {
                byte[] packed = new byte[8 + tag.length];
                ByteBuffer.wrap(packed).order(ByteOrder.BIG_ENDIAN).putLong(offset).put(tag);
                return prefix + Base64.getUrlEncoder().withoutPadding().encodeToString(packed);
            } finally {
                Arrays.fill(tag, (byte) 0);
            }
        } finally {
            if (material != null) {
                Arrays.fill(material, (byte) 0);
            }
        }
    }

    private static boolean verifyToken(String prefix, byte[] message, String token,
                                       OtpWegmanCarterChannelCipher.PadReader pad,
                                       OtpWegmanCarterChannelCipher.ReplayGuard replay) {
        if (message == null || token == null || !token.startsWith(prefix)) {
            return false;
        }
        byte[] packed;
        try {
            packed = Base64.getUrlDecoder().decode(token.substring(prefix.length()));
        } catch (IllegalArgumentException ex) {
            return false;
        }
        if (packed.length != 24) {
            return false;
        }
        ByteBuffer buf = ByteBuffer.wrap(packed).order(ByteOrder.BIG_ENDIAN);
        long offset = buf.getLong();
        byte[] presented = new byte[16];
        buf.get(presented);
        try {
            replay.accept(offset);
        } catch (RuntimeException ex) {
            return false;
        }
        byte[] material = pad.read(offset, PAD_BYTES);
        byte[] expected = null;
        try {
            if (material == null || material.length != PAD_BYTES) {
                return false;
            }
            expected = tag(material, message);
            return MessageDigest.isEqual(expected, presented);
        } finally {
            if (material != null) {
                Arrays.fill(material, (byte) 0);
            }
            if (expected != null) {
                Arrays.fill(expected, (byte) 0);
            }
            Arrays.fill(presented, (byte) 0);
            Arrays.fill(packed, (byte) 0);
        }
    }

    private static byte[] tag(byte[] material, byte[] message) {
        if (material == null || material.length != PAD_BYTES) {
            throw new IllegalStateException("otp pad exhausted");
        }
        byte[] hashKey = Arrays.copyOfRange(material, 0, 16);
        byte[] mask = Arrays.copyOfRange(material, 16, 32);
        byte[] hashed = PolyHash.hash(hashKey, message);
        try {
            byte[] tag = new byte[16];
            for (int i = 0; i < 16; i++) {
                tag[i] = (byte) (hashed[i] ^ mask[i]);
            }
            return tag;
        } finally {
            Arrays.fill(hashKey, (byte) 0);
            Arrays.fill(mask, (byte) 0);
            Arrays.fill(hashed, (byte) 0);
        }
    }

    private static byte[] commandMessage(String envId, String commandId, String type,
                                         String issuedAt, String payload) {
        String msg = n(envId) + "\n" + n(commandId) + "\n" + n(type) + "\n" + n(issuedAt) + "\n" + n(payload);
        return msg.getBytes(StandardCharsets.UTF_8);
    }

    private static String n(String value) {
        return value == null ? "" : value;
    }
}
