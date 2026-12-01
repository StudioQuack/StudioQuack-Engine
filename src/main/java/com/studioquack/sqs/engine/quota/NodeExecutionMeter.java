package com.studioquack.sqs.engine.quota;

import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Local half of the monthly node-activation allowance. Activations increment an
 * in-memory delta that the heartbeat ships as {@code nodeExecutionsDelta}. The
 * control plane's reply is the last committed snapshot; the allowance is spent when
 * {@code consumed + pending + inFlight >= granted}, which puts the engine into limits-exceeded
 * mode ({@link com.studioquack.sqs.engine.halt.ExecutionHaltGuard}). Until the first
 * snapshot arrives this meter admits; the guard keeps the engine offline until that
 * first beat anyway. A reply with {@code enforced: false} stops this meter from counting.
 */
@Component
public class NodeExecutionMeter {

    public static final String ERROR_CODE = "Error_NodeQuotaExhausted";

    public static final String EXHAUSTED_MESSAGE =
            "Monthly node execution limit reached. The engine is in limits-exceeded mode: active runs are paused "
                    + "and new runs are refused until the allowance renews.";

    public static final String RESOURCE_DELTA_KEY = "nodeExecutionsDelta";

    private final AtomicLong pending = new AtomicLong();
    private final AtomicLong inFlight = new AtomicLong();
    private final AtomicBoolean snapshotSeen = new AtomicBoolean();
    private volatile boolean enforced;
    private volatile long granted = Long.MAX_VALUE;
    private volatile long consumed;
    /** {@code periodStart} of the last snapshot; a different one means the allowance renewed. */
    private volatile String periodStart;

    /** One designer-node activation. No-op once the control plane says this tier is not metered. */
    public void recordActivation() {
        if (snapshotSeen.get() && !enforced) {
            return;
        }
        pending.incrementAndGet();
    }

    /**
     * False once a snapshot enforces the allowance and either {@code granted <= 0}
     * (blocked/suspended) or {@code consumed + pending + inFlight >= granted}.
     */
    public synchronized boolean admitNewRun() {
        if (!snapshotSeen.get() || !enforced) {
            return true;
        }
        long allowance = granted;
        if (allowance == Long.MAX_VALUE) {
            return true;
        }
        if (allowance <= 0L) {
            return false;
        }
        long used = Math.max(0L, consumed);
        if (used >= allowance) {
            return false;
        }
        long remaining = allowance - used;
        try {
            long unflushed = Math.addExact(Math.max(0L, pending.get()), Math.max(0L, inFlight.get()));
            return unflushed < remaining;
        } catch (ArithmeticException overflow) {
            return false;
        }
    }

    /** True when local activations (e.g. timer-triggered runs) are waiting to be flushed to the control plane. */
    public boolean hasPendingDelta() {
        return pending.get() > 0L;
    }

    /** Current unflushed local node activations (read-only snapshot for reverse-channel inspection). */
    public long pendingCount() {
        try {
            return Math.addExact(Math.max(0L, pending.get()), Math.max(0L, inFlight.get()));
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }

    /**
     * Detach the unflushed count for this beat into {@code inFlight} so quota enforcement stays
     * active while the long-poll HTTP request is in flight. Restore it via {@link #restoreDelta(long)}
     * if the beat fails or returns no {@code nodeQuota} snapshot.
     */
    public synchronized long drainDelta() {
        long d = pending.getAndSet(0L);
        if (d > 0L) {
            inFlight.addAndGet(d);
        }
        return d;
    }

    public synchronized void restoreDelta(long delta) {
        if (delta > 0L) {
            long curInFlight = inFlight.get();
            long dec = Math.min(curInFlight, delta);
            if (dec > 0L) {
                inFlight.addAndGet(-dec);
            }
            pending.addAndGet(delta);
        }
    }

    /** Apply the heartbeat {@code nodeQuota} object. A missing object leaves the previous snapshot. */
    public synchronized void applySnapshot(Map<String, Object> nodeQuota) {
        applySnapshot(nodeQuota, -1L);
    }

    /**
     * Apply the heartbeat {@code nodeQuota} object and acknowledge {@code shippedDelta} in-flight
     * activations included in that beat's committed {@code consumed} total.
     */
    public synchronized void applySnapshot(Map<String, Object> nodeQuota, long shippedDelta) {
        if (nodeQuota == null || nodeQuota.isEmpty()) {
            if (shippedDelta > 0L) {
                restoreDelta(shippedDelta);
            }
            return;
        }
        Boolean parsedEnforced = parseStrictBoolean(nodeQuota.get("enforced"));
        if (parsedEnforced == null) {
            // Malformed/missing 'enforced' field: keep current enforcement state and restore delta.
            if (shippedDelta > 0L) {
                restoreDelta(shippedDelta);
            }
            return;
        }
        boolean nowEnforced = parsedEnforced;
        snapshotSeen.set(true);
        if (!nowEnforced) {
            enforced = false;
            pending.set(0L);
            inFlight.set(0L);
            return;
        }
        enforced = true;
        if (shippedDelta > 0L) {
            long curInFlight = inFlight.get();
            inFlight.set(Math.max(0L, curInFlight - shippedDelta));
        } else {
            inFlight.set(0L);
        }
        Object start = nodeQuota.get("periodStart");
        String newStart = start == null ? null : String.valueOf(start);
        if (newStart != null && periodStart != null && !newStart.equals(periodStart)) {
            // Renewed: clear prior-period in-flight count; if no beat drain is active, clear pending too.
            inFlight.set(0L);
            if (shippedDelta < 0L) {
                pending.set(0L);
            }
        }
        if (newStart != null) {
            periodStart = newStart;
        }
        granted = asLong(nodeQuota.get("granted"), granted);
        consumed = asLong(nodeQuota.get("consumed"), consumed);
    }

    public static Boolean parseStrictBoolean(Object raw) {
        if (raw instanceof Boolean b) {
            return b;
        }
        if (raw instanceof String s) {
            String t = s.trim();
            if ("true".equalsIgnoreCase(t)) {
                return Boolean.TRUE;
            }
            if ("false".equalsIgnoreCase(t)) {
                return Boolean.FALSE;
            }
        }
        return null;
    }

    private static long asLong(Object raw, long fallback) {
        if (raw instanceof Number number) {
            return number.longValue();
        }
        if (raw instanceof String text && !text.isBlank()) {
            try {
                return Long.parseLong(text.trim());
            } catch (NumberFormatException ignored) {
                return fallback;
            }
        }
        return fallback;
    }
}
