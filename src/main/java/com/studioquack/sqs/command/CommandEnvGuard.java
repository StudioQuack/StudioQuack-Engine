package com.studioquack.sqs.command;

/**
 * Verifies optional {@code envId} fields carried inside daemon command payloads against the
 * daemon's own enrolled environment identity.
 *
 * <p>Commands that omit {@code envId} (such as repair or integrity-probe commands) resolve to the
 * daemon's configured {@code channelEnvId}; commands that carry an explicit {@code envId} are
 * rejected when it mismatches a non-blank {@code channelEnvId}.
 */
public final class CommandEnvGuard {

    public static final String ERROR_ENV_MISMATCH = "Error_EnvMismatch";

    private CommandEnvGuard() {
    }

    public static String resolveAndVerifyEnvId(String payloadEnvId, String channelEnvId) {
        String p = trimToNull(payloadEnvId);
        String c = trimToNull(channelEnvId);
        if (p == null) {
            return c != null ? c : "";
        }
        if (c != null && !c.equals(p)) {
            throw new EnvMismatchException(
                    ERROR_ENV_MISMATCH + ": command payload envId '" + p
                            + "' does not match daemon envId '" + c + "'");
        }
        return p;
    }

    public static final class EnvMismatchException extends IllegalArgumentException {
        public EnvMismatchException(String message) {
            super(message);
        }
    }

    private static String trimToNull(String s) {
        if (s == null) {
            return null;
        }
        String t = s.trim();
        return t.isEmpty() ? null : t;
    }
}
