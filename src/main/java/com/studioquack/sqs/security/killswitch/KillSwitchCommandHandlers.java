package com.studioquack.sqs.security.killswitch;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.channel.command.DaemonCommand;
import com.studioquack.sqs.channel.command.DaemonCommandHandler;
import com.studioquack.sqs.channel.command.DaemonCommandOutcome;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Instant;

/**
 * Applies kill-switch engage and release commands. A stale revision is refused.
 */
@Configuration
public class KillSwitchCommandHandlers {

    private static final ObjectMapper JSON = new ObjectMapper();

    @Bean
    public DaemonCommandHandler killSwitchEngageHandler(KillSwitchGuard guard) {
        return new EngageHandler(guard);
    }

    @Bean
    public DaemonCommandHandler killSwitchReleaseHandler(KillSwitchGuard guard) {
        return new ReleaseHandler(guard);
    }

    public static DaemonCommandHandler engageHandler(KillSwitchGuard guard) {
        return new EngageHandler(guard);
    }

    public static DaemonCommandHandler releaseHandler(KillSwitchGuard guard) {
        return new ReleaseHandler(guard);
    }

    static final class EngageHandler implements DaemonCommandHandler {
        private final KillSwitchGuard guard;

        EngageHandler(KillSwitchGuard guard) {
            this.guard = guard;
        }

        @Override
        public String type() {
            return "kill-switch-engage";
        }

        @Override
        public DaemonCommandOutcome handle(DaemonCommand command) {
            try {
                Payload payload = read(command);
                if (payload.revision <= 0) {
                    return DaemonCommandOutcome.failed(KillSwitchGuard.STALE_REVISION);
                }
                Instant engagedAt = payload.engagedAt == null || payload.engagedAt.isBlank()
                        ? Instant.now() : Instant.parse(payload.engagedAt);
                KillSwitchState state = guard.engage(payload.mode, payload.revision, payload.reason, engagedAt);
                return DaemonCommandOutcome.ok("{\"active\":" + state.active()
                        + ",\"mode\":\"" + state.mode() + "\",\"revision\":" + state.revision() + "}");
            } catch (KillSwitchGuard.StaleKillSwitchRevisionException ex) {
                return DaemonCommandOutcome.failed(ex.getMessage());
            } catch (RuntimeException ex) {
                return DaemonCommandOutcome.failed("kill switch engage refused");
            }
        }
    }

    static final class ReleaseHandler implements DaemonCommandHandler {
        private final KillSwitchGuard guard;

        ReleaseHandler(KillSwitchGuard guard) {
            this.guard = guard;
        }

        @Override
        public String type() {
            return "kill-switch-release";
        }

        @Override
        public DaemonCommandOutcome handle(DaemonCommand command) {
            try {
                Payload payload = read(command);
                if (payload.revision <= 0) {
                    return DaemonCommandOutcome.failed(KillSwitchGuard.STALE_REVISION);
                }
                KillSwitchState state = guard.release(payload.revision);
                return DaemonCommandOutcome.ok("{\"active\":" + state.active()
                        + ",\"revision\":" + state.revision() + "}");
            } catch (KillSwitchGuard.StaleKillSwitchRevisionException ex) {
                return DaemonCommandOutcome.failed(ex.getMessage());
            } catch (RuntimeException ex) {
                return DaemonCommandOutcome.failed("kill switch release refused");
            }
        }
    }

    private static Payload read(DaemonCommand command) {
        if (command == null || command.payload() == null || command.payload().isBlank()) {
            throw new IllegalArgumentException("payload refused");
        }
        try {
            Payload payload = JSON.readValue(command.payload(), Payload.class);
            if (payload == null) {
                throw new IllegalArgumentException("payload refused");
            }
            return payload;
        } catch (IllegalArgumentException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalArgumentException("payload refused");
        }
    }

    static final class Payload {
        public String mode;
        public long revision;
        public String reason;
        public String engagedAt;
    }
}
