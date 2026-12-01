package com.studioquack.sqs.runtime;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Bounded-TTL memory of recently-cancelled runs, keyed by {@code workflowExecutionId} (== the
 * engine businessKey). A cancel-instance command races the in-flight sandbox dispatch(es) it is
 * reaping: a container that was already mid-run when the cancel landed can still produce a terminal
 * result (a sandbox log push, a run-status event) AFTER the process instance is gone. Consulting this
 * guard before mirroring either one to the control plane stops a cancelled run from being
 * resurrected as COMPLETED/FAILED by that late, now-meaningless result.
 *
 * <p><b>Bounded / self-cleaning.</b> Entries expire after {@link #ttl} — long enough to cover the
 * slowest realistic straggler (a container that was mid-{@code CliRunner.run} when interrupted, or a
 * teardown that took a moment) but short enough that the map can never grow without bound: an entry
 * is dropped lazily the next time it is read past its TTL, and a periodic sweep ({@link #sweep})
 * clears anything nobody reads again. The map's steady-state size is therefore bounded by
 * {@code (cancellation rate) × ttl}, not by process lifetime.
 */
@Slf4j
@Component
public class CancelledRunGuard {

    /** Hard cap on tracked cancelled execution IDs after TTL sweep. */
    public static final int MAX_ENTRIES = 16_384;

    private final Map<String, Instant> cancelledAt = new ConcurrentHashMap<>();
    private final Duration ttl;
    private final int maxEntries;

    @Autowired
    public CancelledRunGuard(@Value("${sqs.cancel.suppress-ttl-ms:600000}") long ttlMs) {
        this(ttlMs, MAX_ENTRIES);
    }

    CancelledRunGuard(long ttlMs, int maxEntries) {
        this.ttl = Duration.ofMillis(Math.max(1_000L, ttlMs));
        this.maxEntries = Math.max(1, maxEntries);
    }

    /** Marks {@code workflowExecutionId} as cancelled, starting the suppression TTL now. */
    public void markCancelled(String workflowExecutionId) {
        if (workflowExecutionId == null || workflowExecutionId.isBlank()) {
            return;
        }
        cancelledAt.put(workflowExecutionId, Instant.now());
        if (cancelledAt.size() > maxEntries) {
            enforceCap(workflowExecutionId);
        }
    }

    /**
 * @return true when {@code workflowExecutionId} was cancelled within the last {@link #ttl} — a
 * late log/status for it should be suppressed rather than mirrored to the control plane.
 */
    public boolean isCancelled(String workflowExecutionId) {
        if (workflowExecutionId == null || workflowExecutionId.isBlank()) {
            return false;
        }
        Instant at = cancelledAt.get(workflowExecutionId);
        if (at == null) {
            return false;
        }
        if (Instant.now().isAfter(at.plus(ttl))) {
            cancelledAt.remove(workflowExecutionId, at); // lazy self-clean past TTL
            return false;
        }
        return true;
    }

    /** Periodic backstop sweep so an id nobody ever re-reads still gets reclaimed. */
    @Scheduled(fixedDelayString = "${sqs.cancel.suppress-sweep-ms:300000}",
            initialDelayString = "${sqs.cancel.suppress-sweep-ms:300000}")
    public void sweep() {
        Instant cutoff = Instant.now().minus(ttl);
        cancelledAt.entrySet().removeIf(e -> e.getValue().isBefore(cutoff));
        if (cancelledAt.size() > maxEntries) {
            enforceCap(null);
        }
    }

    private synchronized void enforceCap(String protectedKey) {
        if (cancelledAt.size() <= maxEntries) {
            return;
        }
        Instant cutoff = Instant.now().minus(ttl);
        cancelledAt.entrySet().removeIf(e -> e.getValue().isBefore(cutoff));
        int excess = cancelledAt.size() - maxEntries;
        if (excess <= 0) {
            return;
        }
        cancelledAt.entrySet().stream()
                .filter(e -> !e.getKey().equals(protectedKey))
                .sorted(Comparator.comparing(Map.Entry::getValue))
                .limit(excess)
                .map(Map.Entry::getKey)
                .toList()
                .forEach(cancelledAt::remove);
    }

    /** @return how many cancelled ids are currently remembered (diagnostics / test assertion). */
    public int size() {
        return cancelledAt.size();
    }
}
