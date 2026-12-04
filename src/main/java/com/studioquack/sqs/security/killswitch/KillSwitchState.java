package com.studioquack.sqs.security.killswitch;

import java.time.Instant;

/**
 * Sealed kill-switch latch. A higher revision replaces a lower one.
 */
public record KillSwitchState(boolean active, String mode, long revision, String reason, Instant engagedAt) {

    public static KillSwitchState inactive() {
        return new KillSwitchState(false, null, 0L, null, null);
    }

    public boolean isolates() {
        return active && "ISOLATE_AND_ZEROIZE".equals(mode);
    }
}
