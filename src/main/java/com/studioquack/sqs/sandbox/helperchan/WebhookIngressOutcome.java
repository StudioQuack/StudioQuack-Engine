package com.studioquack.sqs.sandbox.helperchan;

import java.util.List;
import java.util.Map;

/**
 * Structured ingress outcome reported by a node invoked in {@code invocationMode = "ingress"}
 * (via any of the three supported channels: {@code /v1/helper/webhook-*} HTTP endpoints,
 * {@code sqEvent:::} stdout markers, or stateful {@code /invoke} direct JSON keys).
 */
public record WebhookIngressOutcome(
        WebhookChallenge challenge,
        WebhookReject reject,
        List<WebhookEmittedEvent> events) {

    /** Hard per-invocation cap on emitted webhook events to bound memory and fan-out. */
    public static final int MAX_EVENTS = 100;

    public WebhookIngressOutcome {
        events = events == null ? List.of() : List.copyOf(events);
    }

    /** True when none of challenge, reject, or emitted events were reported. */
    public boolean isEmpty() {
        return challenge == null && reject == null && events.isEmpty();
    }

    /** Verification handshake response (e.g. GET challenge or URL-verification reply). */
    public record WebhookChallenge(int status, String contentType, String body) {
        private static final java.util.Set<Integer> ALLOWED_STATUSES = java.util.Set.of(200, 201, 202, 204);
        public static final int MAX_BODY_CHARS = 65_536;

        public WebhookChallenge {
            status = ALLOWED_STATUSES.contains(status) ? status : 200;
            contentType = sanitizeChallengeContentType(contentType);
            if (body == null) {
                body = "";
            } else if (body.length() > MAX_BODY_CHARS) {
                body = body.substring(0, MAX_BODY_CHARS);
            }
        }

        private static String sanitizeChallengeContentType(String raw) {
            if (raw == null || raw.isBlank()) {
                return "text/plain; charset=utf-8";
            }
            String cleaned = raw.replace("\r", "").replace("\n", "").trim();
            int semi = cleaned.indexOf(';');
            String essence = (semi >= 0 ? cleaned.substring(0, semi) : cleaned)
                    .trim()
                    .toLowerCase(java.util.Locale.ROOT);
            if ("application/json".equals(essence)) {
                return "application/json";
            }
            return "text/plain; charset=utf-8";
        }
    }

    /** Clean rejection raised by node code (e.g. invalid provider HMAC signature). */
    public record WebhookReject(int status, String reason) {
        private static final java.util.Set<Integer> ALLOWED_REJECT_STATUSES =
                java.util.Set.of(400, 401, 403, 404, 405, 409, 410, 415, 422, 429);

        public WebhookReject {
            status = ALLOWED_REJECT_STATUSES.contains(status) ? status : 401;
            reason = (reason == null || reason.isBlank()) ? "unauthorized" : reason;
            if (reason.length() > 512) {
                reason = reason.substring(0, 512);
            }
        }
    }

    /** One normalized inbound event emitted by node code for engine correlation. */
    public record WebhookEmittedEvent(
            String idempotencyKey,
            String correlationKey,
            Map<String, Object> payload) {
        public WebhookEmittedEvent {
            payload = payload == null ? Map.of() : payload;
        }
    }
}
