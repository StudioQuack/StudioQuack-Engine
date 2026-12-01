package com.studioquack.sqs.status;

import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Virtual-thread emitter for BPMN node logs and {@link ChannelSandboxLogCallback} STARTED /
 * terminal posts. Maintains one FIFO mailbox and at most one active virtual worker per
 * {@code (runId, nodeId)} lane so {@code STARTED} is strictly delivered before {@code COMPLETED},
 * while bounding total queued tasks at {@link #QUEUE_BOUND} (2048) with drop-oldest backpressure.
 */
@Slf4j
@Component
public class AsyncSandboxLogDispatcher {

    /** Chosen bound: 2048. A ~1000-node burst × STARTED+terminal fits; drop-oldest under overload. */
    public static final int QUEUE_BOUND = 2048;

    /** Production drain budget for {@link #awaitRun}; never wait longer than this. */
    public static final Duration AWAIT_RUN_TIMEOUT = Duration.ofSeconds(2);

    private static final long LOSSY_RUN_TTL_NANOS = TimeUnit.MINUTES.toNanos(30);
    private static final int MAX_LOSSY_RUN_ENTRIES = 16_384;

    private static final class Work {
        final String runId;
        final String nodeId;
        final String laneKey;
        final Runnable task;
        boolean started;
        boolean evicted;

        Work(String runId, String nodeId, Runnable task) {
            this.runId = runId;
            this.nodeId = nodeId;
            this.laneKey = runId + '\0' + nodeId;
            this.task = task;
        }
    }

    private static final class Lane {
        final ArrayDeque<Work> mailbox = new ArrayDeque<>();
        boolean workerRunning;
    }

    private final Object queueLock = new Object();
    private final Map<String, Lane> lanes = new HashMap<>();
    private final ArrayDeque<Work> globalPending = new ArrayDeque<>(QUEUE_BOUND);
    private int queuedCount;
    /** Queued + executing count per workflowExecutionId; removed atomically when it hits zero. */
    private final ConcurrentHashMap<String, Integer> inFlightByRun = new ConcurrentHashMap<>();
    /**
     * Runs that lost at least one log post (runId -> markedAtNanos), bounded by 30m TTL.
     */
    private final ConcurrentHashMap<String, Long> lossyRuns = new ConcurrentHashMap<>();
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicInteger inFlight = new AtomicInteger();
    private final AtomicBoolean saturating = new AtomicBoolean();
    private final AtomicInteger droppedInBurst = new AtomicInteger();
    private final Object idleMonitor = new Object();

    public AsyncSandboxLogDispatcher() {
    }

    /**
     * Per-node ordering: tasks for the same (runId, nodeId) run FIFO (STARTED before terminal if
     * enqueued in that order). Different nodes may run in parallel on virtual threads.
     */
    public void enqueue(String workflowExecutionId, String nodeId, Runnable task) {
        try {
            if (task == null
                    || workflowExecutionId == null || workflowExecutionId.isBlank()
                    || nodeId == null || nodeId.isBlank()) {
                return;
            }
            offerDropOldest(new Work(workflowExecutionId, nodeId, task));
        } catch (Throwable t) {
            log.warn("sandbox-log dispatcher enqueue failed (run={} node={})",
                    workflowExecutionId, nodeId, t);
        }
    }

    /** Test hook: block until the queue is empty and no lane is running, or timeout. */
    public boolean awaitIdle(Duration timeout) {
        try {
            long nanos = timeout == null ? 0L : timeout.toNanos();
            long deadline = System.nanoTime() + Math.max(0L, nanos);
            synchronized (idleMonitor) {
                while (!isIdle()) {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0L) {
                        return isIdle();
                    }
                    idleMonitor.wait(Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remaining)));
                }
                return true;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return isIdle();
        } catch (Throwable ignored) {
            return isIdle();
        }
    }

    /**
     * Block until this run has no queued or in-flight sandbox-log work, or the (capped) timeout
     * elapses. Production FAILED/CANCELED status uses this so terminal log rows reach the control
     * plane before the run-index flip.
     *
     * @return {@code true} when the run is idle, {@code false} on timeout / interrupt / fault
     */
    public boolean awaitRun(String workflowExecutionId, Duration timeout) {
        try {
            if (workflowExecutionId == null || workflowExecutionId.isBlank()) {
                return true;
            }
            Duration capped = capAwaitRunTimeout(timeout);
            long deadline = System.nanoTime() + Math.max(0L, capped.toNanos());
            synchronized (idleMonitor) {
                while (hasWorkForRun(workflowExecutionId)) {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0L) {
                        return !hasWorkForRun(workflowExecutionId);
                    }
                    idleMonitor.wait(Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remaining)));
                }
                return true;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return !hasWorkForRun(workflowExecutionId);
        } catch (Throwable ignored) {
            return workflowExecutionId == null
                    || workflowExecutionId.isBlank()
                    || !hasWorkForRun(workflowExecutionId);
        }
    }

    /** Records that a log post for this run did not reach the backend's store. Never throws. */
    public void markLossy(String workflowExecutionId) {
        if (workflowExecutionId == null || workflowExecutionId.isBlank()) {
            return;
        }
        long now = System.nanoTime();
        lossyRuns.put(workflowExecutionId, now);
        if (lossyRuns.size() > 1024) {
            pruneExpiredLossyRuns(now);
        }
    }

    /** True (and cleared) when the run lost a log post within the 30m TTL window. */
    public boolean consumeLossy(String workflowExecutionId) {
        if (workflowExecutionId == null) {
            return false;
        }
        Long markedAt = lossyRuns.remove(workflowExecutionId);
        if (markedAt == null) {
            return false;
        }
        return (System.nanoTime() - markedAt) <= LOSSY_RUN_TTL_NANOS;
    }

    private void pruneExpiredLossyRuns(long nowNanos) {
        lossyRuns.entrySet().removeIf(e -> (nowNanos - e.getValue()) > LOSSY_RUN_TTL_NANOS);
        if (lossyRuns.size() > MAX_LOSSY_RUN_ENTRIES) {
            var it = lossyRuns.keySet().iterator();
            while (lossyRuns.size() > MAX_LOSSY_RUN_ENTRIES && it.hasNext()) {
                it.next();
                it.remove();
            }
        }
    }

    /** Test hook: current queued (not yet running) count. */
    public int queuedCount() {
        synchronized (queueLock) {
            return queuedCount;
        }
    }

    @PreDestroy
    public void shutdown() {
        running.set(false);
        workers.shutdownNow();
    }

    private boolean isIdle() {
        synchronized (queueLock) {
            return queuedCount == 0 && inFlight.get() == 0;
        }
    }

    private boolean hasWorkForRun(String runId) {
        Integer count = inFlightByRun.get(runId);
        return count != null && count > 0;
    }

    /** Null → default; never longer than {@link #AWAIT_RUN_TIMEOUT}; never negative. */
    private static Duration capAwaitRunTimeout(Duration timeout) {
        Duration effective = timeout == null ? AWAIT_RUN_TIMEOUT : timeout;
        if (effective.isNegative() || effective.isZero()) {
            return Duration.ZERO;
        }
        return effective.compareTo(AWAIT_RUN_TIMEOUT) > 0 ? AWAIT_RUN_TIMEOUT : effective;
    }

    private void offerDropOldest(Work work) {
        if (!running.get()) {
            return;
        }
        boolean spawnWorker = false;
        Lane targetLane;
        Work evictedWork = null;
        synchronized (queueLock) {
            if (!running.get()) {
                return;
            }
            if (queuedCount >= QUEUE_BOUND) {
                evictedWork = evictOldestWaitingLocked();
            }
            targetLane = lanes.computeIfAbsent(work.laneKey, k -> new Lane());
            targetLane.mailbox.addLast(work);
            globalPending.addLast(work);
            queuedCount++;
            inFlight.incrementAndGet();
            incrementPerRun(work.runId);
            if (!targetLane.workerRunning) {
                targetLane.workerRunning = true;
                spawnWorker = true;
            }
            if (evictedWork == null && saturating.get() && queuedCount < QUEUE_BOUND) {
                if (saturating.compareAndSet(true, false)) {
                    droppedInBurst.set(0);
                }
            }
        }
        if (evictedWork != null) {
            int dropped = droppedInBurst.incrementAndGet();
            markLossy(evictedWork.runId);
            if (saturating.compareAndSet(false, true)) {
                log.warn("sandbox-log dispatcher saturated; dropping oldest (dropped={} run={} node={})",
                        dropped, evictedWork.runId, evictedWork.nodeId);
            }
            decrementInFlight(evictedWork.runId);
        }
        if (spawnWorker) {
            workers.execute(() -> drainLane(work.laneKey, targetLane));
        }
    }

    private Work evictOldestWaitingLocked() {
        while (!globalPending.isEmpty()) {
            Work candidate = globalPending.pollFirst();
            if (candidate == null || candidate.started || candidate.evicted) {
                continue;
            }
            candidate.evicted = true;
            queuedCount--;
            Lane lane = lanes.get(candidate.laneKey);
            if (lane != null) {
                lane.mailbox.removeFirstOccurrence(candidate);
                if (lane.mailbox.isEmpty() && !lane.workerRunning) {
                    lanes.remove(candidate.laneKey, lane);
                }
            }
            return candidate;
        }
        return null;
    }

    private void drainLane(String laneKey, Lane lane) {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            Work next = null;
            synchronized (queueLock) {
                while (!lane.mailbox.isEmpty()) {
                    Work candidate = lane.mailbox.pollFirst();
                    if (candidate != null && !candidate.evicted) {
                        candidate.started = true;
                        queuedCount--;
                        trimGlobalPendingHeadLocked();
                        next = candidate;
                        break;
                    }
                }
                if (next == null) {
                    lane.workerRunning = false;
                    lanes.remove(laneKey, lane);
                    return;
                }
            }
            try {
                next.task.run();
            } catch (Throwable t) {
                markLossy(next.runId);
                log.warn("sandbox-log dispatcher task failed (run={} node={})",
                        next.runId, next.nodeId, t);
            } finally {
                decrementInFlight(next.runId);
            }
        }
        // Shutdown / interrupt cleanup: drain any remaining items on this lane so counts hit zero.
        synchronized (queueLock) {
            while (!lane.mailbox.isEmpty()) {
                Work abandoned = lane.mailbox.pollFirst();
                if (abandoned != null && !abandoned.evicted && !abandoned.started) {
                    abandoned.evicted = true;
                    queuedCount--;
                    markLossy(abandoned.runId);
                    decrementInFlight(abandoned.runId);
                }
            }
            lane.workerRunning = false;
            lanes.remove(laneKey, lane);
        }
    }

    private void trimGlobalPendingHeadLocked() {
        while (!globalPending.isEmpty()) {
            Work head = globalPending.peekFirst();
            if (head != null && (head.started || head.evicted)) {
                globalPending.pollFirst();
            } else {
                break;
            }
        }
    }

    private void incrementPerRun(String runId) {
        inFlightByRun.compute(runId, (k, cur) -> cur == null ? 1 : cur + 1);
    }

    /** @return {@code true} when this run has no remaining queued/in-flight work */
    private boolean decrementPerRun(String runId) {
        Integer updated = inFlightByRun.compute(runId, (k, cur) -> {
            if (cur == null || cur <= 1) {
                return null;
            }
            return cur - 1;
        });
        return updated == null;
    }

    private void decrementInFlight(String runId) {
        boolean runIdle = decrementPerRun(runId);
        boolean allIdle = inFlight.decrementAndGet() <= 0;
        if (runIdle || allIdle) {
            synchronized (idleMonitor) {
                idleMonitor.notifyAll();
            }
        }
    }
}
