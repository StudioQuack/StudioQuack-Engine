package com.studioquack.sqs.security.otp;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.common.security.entropy.IHardwareEntropySource;
import com.studioquack.common.security.entropy.LinuxHwrngEntropySource;
import com.studioquack.sqs.channel.command.DaemonCommand;
import com.studioquack.sqs.channel.command.DaemonCommandHandler;
import com.studioquack.sqs.channel.command.DaemonCommandOutcome;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.UUID;

/**
 * Mints an M2M pad on this daemon and activates a channel pad that is already on disk.
 * The command result names the pad and its length. It does not carry pad bytes.
 */
@Configuration
public class OtpPadCommandHandlers {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int DEFAULT_BYTES = 4096;
    private static final int MAX_BYTES = 1_048_576;

    @Bean
    public DaemonCommandHandler createM2mOtpPadHandler(OtpPadStore store,
                                                       ObjectProvider<OtpPadCursorRepository> cursors) {
        return createM2m(store, new LinuxHwrngEntropySource(false), cursors.getIfAvailable());
    }

    @Bean
    public DaemonCommandHandler activateChannelOtpPadHandler(OtpPadStore store,
                                                             ObjectProvider<OtpPadCursorRepository> cursors) {
        return activate(store, cursors.getIfAvailable());
    }

    public static DaemonCommandHandler createM2m(OtpPadStore store, IHardwareEntropySource entropy,
                                                 OtpPadCursorRepository cursors) {
        return new CreateM2m(store, entropy, cursors);
    }

    public static DaemonCommandHandler activate(OtpPadStore store, OtpPadCursorRepository cursors) {
        return new Activate(store, cursors);
    }

    static final class CreateM2m implements DaemonCommandHandler {
        private final OtpPadStore store;
        private final IHardwareEntropySource entropy;
        private final OtpPadCursorRepository cursors;

        CreateM2m(OtpPadStore store, IHardwareEntropySource entropy, OtpPadCursorRepository cursors) {
            this.store = store;
            this.entropy = entropy;
            this.cursors = cursors;
        }

        @Override
        public String type() {
            return "create-m2m-otp-pad";
        }

        @Override
        public DaemonCommandOutcome handle(DaemonCommand command) {
            byte[] pad = null;
            try {
                Payload payload = read(command);
                int size = payload.sizeBytes <= 0 ? DEFAULT_BYTES : Math.min(payload.sizeBytes, MAX_BYTES);
                String padId = payload.padId == null || payload.padId.isBlank()
                        ? "m2m-" + UUID.randomUUID().toString().replace("-", "").substring(0, 16)
                        : payload.padId.trim();
                pad = readEntropy(entropy, size);
                store.create(padId, pad);
                remember(cursors, padId, "M2M", payload.apiKeyId, size, "ACTIVE");
                return DaemonCommandOutcome.ok("{\"padId\":\"" + padId + "\",\"sizeBytes\":" + size
                        + ",\"status\":\"ACTIVE\"}");
            } catch (RuntimeException ex) {
                return DaemonCommandOutcome.failed("m2m pad refused");
            } finally {
                if (pad != null) {
                    Arrays.fill(pad, (byte) 0);
                }
            }
        }
    }

    static final class Activate implements DaemonCommandHandler {
        private final OtpPadStore store;
        private final OtpPadCursorRepository cursors;

        Activate(OtpPadStore store, OtpPadCursorRepository cursors) {
            this.store = store;
            this.cursors = cursors;
        }

        @Override
        public String type() {
            return "activate-channel-otp-pad";
        }

        @Override
        public DaemonCommandOutcome handle(DaemonCommand command) {
            try {
                Payload payload = read(command);
                if (payload.padId == null || payload.padId.isBlank()) {
                    return DaemonCommandOutcome.failed("pad id refused");
                }
                store.activate(payload.padId.trim());
                remember(cursors, payload.padId.trim(), "CHANNEL", null, 0, "ACTIVE");
                return DaemonCommandOutcome.ok("{\"padId\":\"" + payload.padId.trim() + "\",\"status\":\"ACTIVE\"}");
            } catch (RuntimeException ex) {
                return DaemonCommandOutcome.failed("channel pad refused");
            }
        }
    }

    private static byte[] readEntropy(IHardwareEntropySource entropy, int size) {
        byte[] out = new byte[size];
        int filled = 0;
        while (filled < size) {
            int n = Math.min(size - filled, IHardwareEntropySource.MAX_BYTES);
            byte[] chunk = entropy.nextBytes(n);
            System.arraycopy(chunk, 0, out, filled, n);
            Arrays.fill(chunk, (byte) 0);
            filled += n;
        }
        return out;
    }

    private static void remember(OtpPadCursorRepository cursors, String padId, String scope, String apiKeyId,
                                 long totalBytes, String status) {
        if (cursors == null) {
            return;
        }
        OtpPadCursorEntity row = new OtpPadCursorEntity();
        row.setId(new OtpPadCursorEntity.Key(padId, scope));
        row.setScope(scope);
        row.setApiKeyId(apiKeyId);
        row.setTotalBytes(totalBytes);
        row.setNextOffsetBytes(0);
        row.setStatus(status);
        row.setUpdatedAt(OffsetDateTime.now());
        cursors.save(row);
    }

    private static Payload read(DaemonCommand command) {
        if (command == null || command.payload() == null || command.payload().isBlank()) {
            return new Payload();
        }
        try {
            Payload payload = JSON.readValue(command.payload(), Payload.class);
            return payload == null ? new Payload() : payload;
        } catch (Exception ex) {
            throw new IllegalArgumentException("payload refused");
        }
    }

    static final class Payload {
        public String padId;
        public int sizeBytes;
        public String apiKeyId;
    }
}
