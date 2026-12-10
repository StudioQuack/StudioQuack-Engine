package com.studioquack.sqs.status;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Records the {@link RunLogMode} and probe marker for each in-flight run, keyed by its
 * {@code businessKey} (== {@code workflowExecutionId}).
 */
@Slf4j
@Component
public class RunLogModeRegistry {

    /** Soft cap that triggers a TTL sweep; steady state is far below this (one entry per live run). */
    static final int SWEEP_THRESHOLD = 10_000;

    /** A leaked entry older than this is reclaimed on the next write. */
    static final long ENTRY_TTL_MS = 24L * 60 * 60 * 1000;

    private final Map<String, Entry> modes = new ConcurrentHashMap<>();
    private final Map<String, Long> probeRuns = new ConcurrentHashMap<>();

    private record Entry(RunLogMode mode, long registeredAtMs) {
    }

    /**
     * Registers {@code mode} for {@code businessKey} iff no mode is registered yet (first writer wins).
     */
    public boolean registerIfAbsent(String businessKey, RunLogMode mode) {
        if (businessKey == null || businessKey.isBlank() || mode == null) {
            return false;
        }
        maybeSweep();
        Entry prior = modes.putIfAbsent(businessKey, new Entry(mode, System.currentTimeMillis()));
        boolean created = prior == null;
        if (created) {
            log.debug("run-log-mode: registered {} for run={}", mode, businessKey);
        }
        return created;
    }

    /** Marks a run as a system integrity probe so local quota metering skips it. */
    public void markIntegrityProbe(String businessKey) {
        if (businessKey == null || businessKey.isBlank()) {
            return;
        }
        maybeSweep();
        probeRuns.put(businessKey, System.currentTimeMillis());
    }

    /** True when {@code businessKey} was started as a system integrity probe. */
    public boolean isIntegrityProbe(String businessKey) {
        if (businessKey == null || businessKey.isBlank()) {
            return false;
        }
        return probeRuns.containsKey(businessKey);
    }

    // Unknown or unregistered runs fail closed to METADATA_ONLY so payloads stay on this host.
    public RunLogMode modeOf(String businessKey) {
        if (businessKey == null || businessKey.isBlank()) {
            return RunLogMode.METADATA_ONLY;
        }
        Entry entry = modes.get(businessKey);
        return entry == null ? RunLogMode.METADATA_ONLY : entry.mode();
    }

    /** True when the run ships metadata and keeps payloads on this host. */
    public boolean isMetadataOnly(String businessKey) {
        return modeOf(businessKey) == RunLogMode.METADATA_ONLY;
    }

    /** True for a live designer mirror. */
    public boolean isDesignerStream(String businessKey) {
        return modeOf(businessKey) == RunLogMode.DESIGNER_STREAM;
    }

    /**
     * Aligns a function-port child's mode with its parent when PROCESS_STARTED raced registration.
     */
    public void override(String businessKey, RunLogMode mode) {
        if (businessKey == null || businessKey.isBlank() || mode == null) {
            return;
        }
        maybeSweep();
        modes.put(businessKey, new Entry(mode, System.currentTimeMillis()));
    }

    /** Drops the entries for a run that has reached its terminal boundary. Never throws. */
    public void remove(String businessKey) {
        if (businessKey == null || businessKey.isBlank()) {
            return;
        }
        modes.remove(businessKey);
        probeRuns.remove(businessKey);
    }

    /** Test/diagnostic hook: number of live entries. */
    public int size() {
        return modes.size();
    }

    private void maybeSweep() {
        long cutoff = System.currentTimeMillis() - ENTRY_TTL_MS;
        if (modes.size() >= SWEEP_THRESHOLD) {
            modes.entrySet().removeIf(e -> e.getValue().registeredAtMs() < cutoff);
        }
        if (probeRuns.size() >= SWEEP_THRESHOLD) {
            probeRuns.entrySet().removeIf(e -> e.getValue() < cutoff);
        }
    }
}
