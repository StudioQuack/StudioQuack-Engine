package com.studioquack.sqs.status;

import com.studioquack.sqs.status.log.SandboxLogStore;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Component;

/**
 * It fans one node record out to two destinations, each independent and best-effort: Local store (
 * {@link SandboxLogStore} → {@code sandbox_log}) — ALWAYS. The daemon keeps its own log record;
 * pruning it later is the owner's call, and the control plane copy is the continuation of whatever
 * was pruned, never a duplicate kept in sync.
 */
@Slf4j
@Primary
@Component
public class CompositeSandboxLogCallback implements SandboxLogCallback {

    private final ObjectProvider<SandboxLogCallback> callbacks;
    private final SandboxLogStore localStore;
    private final RunLogModeRegistry runLogModeRegistry;
    /** Optional. Production runs hand metadata here instead of the full-log mirror. */
    private ChannelNodeMetadataDispatcher metadataDispatcher;

    /** The channel/logging impl, resolved once (lazily) so bean construction can never cycle. */
    private volatile SandboxLogCallback backendMirror;

    public CompositeSandboxLogCallback(ObjectProvider<SandboxLogCallback> callbacks,
                                       SandboxLogStore localStore,
                                       RunLogModeRegistry runLogModeRegistry) {
        this.callbacks = callbacks;
        this.localStore = localStore;
        this.runLogModeRegistry = runLogModeRegistry;
    }

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    public void setMetadataDispatcher(ChannelNodeMetadataDispatcher metadataDispatcher) {
        this.metadataDispatcher = metadataDispatcher;
    }

    @Override
    public void report(SandboxLogRecord record) {
        if (record == null) {
            return;
        }
        String logId = null;
        try {
            logId = localStore.save(record);
        } catch (Exception e) {
            log.debug("sandbox-log[composite]: local store fault ({})", e.toString());
        }
        if (isMetadataOnly(record.workflowExecutionId())) {
            offerMetadata(logId == null ? record : record.withLogId(logId));
            return;
        }
        try {
            // The local row id rides the mirror copy as {@code logId}: the same attempt then carries
            // the same identity on every lane, so the control plane can recognise a re-delivery.
            backendMirror().report(logId == null ? record : record.withLogId(logId));
        } catch (Exception e) {
            log.debug("sandbox-log[composite]: BE mirror fault ({})", e.toString());
        }
    }

    @Override
    public void reportStarted(SandboxStartRecord record) {
        if (record == null) {
            return;
        }
        String logId = null;
        try {
            logId = localStore.saveStarted(record);
        } catch (Exception e) {
            log.debug("sandbox-log[composite]: local STARTED store fault ({})", e.toString());
        }
        if (isMetadataOnly(record.workflowExecutionId())) {
            if (metadataDispatcher != null) {
                metadataDispatcher.offerStarted(logId == null ? record : record.withLogId(logId));
            }
            return;
        }
        try {
            // Same identity threading as report(): the STARTED row's local id rides the mirror copy.
            backendMirror().reportStarted(logId == null ? record : record.withLogId(logId));
        } catch (Exception e) {
            log.debug("sandbox-log[composite]: BE STARTED mirror fault ({})", e.toString());
        }
    }

    private void offerMetadata(SandboxLogRecord record) {
        if (metadataDispatcher == null || record == null) {
            return;
        }
        try {
            metadataDispatcher.offer(record);
        } catch (RuntimeException e) {
            log.debug("sandbox-log[composite]: metadata offer failed ({})", e.toString());
        }
    }

    private boolean isMetadataOnly(String workflowExecutionId) {
        try {
            return runLogModeRegistry != null && runLogModeRegistry.isMetadataOnly(workflowExecutionId);
        } catch (RuntimeException e) {
            // Fail closed to metadata-only if run-log-mode lookup fails.
            return true;
        }
    }

    /** The one non-composite {@link SandboxLogCallback} bean (channel when on, logging otherwise). */
    private SandboxLogCallback backendMirror() {
        SandboxLogCallback resolved = backendMirror;
        if (resolved == null) {
            synchronized (this) {
                resolved = backendMirror;
                if (resolved == null) {
                    resolved = callbacks.stream()
                            .filter(cb -> cb != this && !(cb instanceof CompositeSandboxLogCallback))
                            .findFirst()
                            .orElseGet(LoggingFallback::new);
                    backendMirror = resolved;
                }
            }
        }
        return resolved;
    }

    /** Last-resort no-op when neither channel impl is wired (a bare slice test). */
    private static final class LoggingFallback implements SandboxLogCallback {
        @Override
        public void report(SandboxLogRecord record) {
            // no-op: local store already ran
        }

        @Override
        public void reportStarted(SandboxStartRecord record) {
            // no-op
        }
    }
}
