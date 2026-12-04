package com.studioquack.common.enums.flow;

import java.util.Locale;

/**
 * Server-stamped reason a run started. Only a designer test streams node payloads.
 */
public enum RunOrigin {
    DESIGNER_TEST,
    DEPLOYED_MANUAL,
    WEBHOOK,
    M2M_EXTERNAL,
    TIMER,
    MESSAGE_SIGNAL,
    AGENTIC,
    SUB_PI,
    INTEGRITY_PROBE;

    public boolean isDesignerTest() {
        return this == DESIGNER_TEST;
    }

    /** Unknown or blank text fails closed to a production origin. */
    public static RunOrigin parse(String raw) {
        if (raw == null || raw.isBlank()) {
            return DEPLOYED_MANUAL;
        }
        try {
            return RunOrigin.valueOf(raw.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException ex) {
            return DEPLOYED_MANUAL;
        }
    }
}
