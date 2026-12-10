package com.studioquack.sqs.status;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.channel.ChannelHttp;
import com.studioquack.sqs.channel.ChannelHttpClients;
import com.studioquack.sqs.channel.OutboundBaseHolder;
import com.studioquack.sqs.channel.config.SqsChannelProperties;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.net.URLEncoder;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Ships metadata JSON for a production run. The body never contains node payloads or streams.
 */
@Slf4j
@Component
@ConditionalOnProperty(prefix = "sqs.channel", name = "enabled", havingValue = "true")
public class ChannelNodeMetadataDispatcher {

    static final int MAX_BATCH = 500;
    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    private final SqsChannelProperties props;
    private final String backendBaseUrl;
    private final ChannelHttpClients httpClients;
    private final ObjectMapper mapper;
    private final OutboundBaseHolder outboundBaseHolder;
    private final ConcurrentHashMap<String, List<MetadataItem>> pending = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler;

    @Autowired(required = false)
    private com.studioquack.sqs.engine.halt.ExecutionHaltGuard executionHaltGuard;

    @Autowired(required = false)
    private org.springframework.beans.factory.ObjectProvider<com.studioquack.sqs.runtime.SubProcessCompletionRegistry> subProcessRegistry;

    public ChannelNodeMetadataDispatcher(SqsChannelProperties props,
                                         @Value("${sqs.backend.base-url:}") String backendBaseUrl,
                                         ChannelHttpClients httpClients,
                                         ObjectMapper mapper,
                                         OutboundBaseHolder outboundBaseHolder) {
        this.props = props;
        this.backendBaseUrl = backendBaseUrl;
        this.httpClients = httpClients;
        this.mapper = mapper;
        this.outboundBaseHolder = outboundBaseHolder;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "node-metadata-flush");
            thread.setDaemon(true);
            return thread;
        });
        this.scheduler.scheduleWithFixedDelay(this::flushAllSafely, 5, 5, TimeUnit.SECONDS);
    }

    @PreDestroy
    void shutdown() {
        scheduler.shutdownNow();
    }

    /** Buffers one terminal row. Payloads on the record stay on the host. */
    public void offer(SandboxLogCallback.SandboxLogRecord record) {
        if (record == null || record.workflowExecutionId() == null || record.nodeId() == null) {
            return;
        }
        String runId = record.workflowExecutionId();
        List<MetadataItem> rows = pending.computeIfAbsent(runId, id -> new ArrayList<>());
        synchronized (rows) {
            rows.add(MetadataItem.from(record));
        }
        // Flush FAILED rows immediately so incident retry does not race the periodic timer on held runs.
        if ("FAILED".equalsIgnoreCase(record.status()) || "ERROR".equalsIgnoreCase(record.status())) {
            try {
                scheduler.execute(() -> flush(runId));
            } catch (RuntimeException ignored) {
                // Periodic flush still runs if the executor is shutting down.
            }
        }
    }

    /** Buffers a started marker with no streams. */
    public void offerStarted(SandboxLogCallback.SandboxStartRecord record) {
        if (record == null || record.workflowExecutionId() == null || record.nodeId() == null) {
            return;
        }
        List<MetadataItem> rows = pending.computeIfAbsent(record.workflowExecutionId(), id -> new ArrayList<>());
        synchronized (rows) {
            rows.add(MetadataItem.started(record));
        }
    }

    /** Posts the buffered rows for one run. Returns false when the control plane refuses them. */
    public boolean flush(String workflowExecutionId) {
        if (workflowExecutionId == null || workflowExecutionId.isBlank()) {
            return true;
        }
        List<MetadataItem> rows = pending.remove(workflowExecutionId);
        if (rows == null || rows.isEmpty()) {
            return true;
        }
        synchronized (rows) {
            if (rows.isEmpty()) {
                return true;
            }
        }
        if (backendBaseUrl == null || backendBaseUrl.isBlank()) {
            return true;
        }
        boolean ok = true;
        for (int from = 0; from < rows.size(); from += MAX_BATCH) {
            List<MetadataItem> chunk = rows.subList(from, Math.min(from + MAX_BATCH, rows.size()));
            if (!post(workflowExecutionId, chunk)) {
                ok = false;
            }
        }
        return ok;
    }

    private void flushAllSafely() {
        try {
            for (String runId : List.copyOf(pending.keySet())) {
                flush(runId);
            }
        } catch (RuntimeException ex) {
            log.debug("node-metadata: periodic flush failed ({})", ex.toString());
        }
    }

    private boolean post(String workflowExecutionId, List<MetadataItem> rows) {
        try {
            String reportRunId = resolveReportRunId(workflowExecutionId);
            String url = outboundBaseHolder.currentEnvironmentBase(props.environmentBase(backendBaseUrl))
                    + "/runs/" + URLEncoder.encode(reportRunId, StandardCharsets.UTF_8)
                    + "/node-metadata/batch";
            String body = mapper.writeValueAsString(rows);
            HttpResponse<String> resp = ChannelHttp.postJson(
                    httpClients.get(), url, props.getBearer(), body, TIMEOUT);
            if (!ChannelHttp.isOk(resp.statusCode())) {
                if (executionHaltGuard != null) {
                    executionHaltGuard.observeLogRefusal(resp.statusCode(), resp.body());
                }
                log.warn("node-metadata: control plane {} for run={}", resp.statusCode(), reportRunId);
                return false;
            }
            return true;
        } catch (Exception ex) {
            log.warn("node-metadata: post failed for run={}: {}", workflowExecutionId, ex.toString());
            return false;
        }
    }

    private String resolveReportRunId(String workflowExecutionId) {
        try {
            if (subProcessRegistry != null) {
                var reg = subProcessRegistry.getIfAvailable();
                if (reg != null) {
                    return reg.resolveReportableRunId(workflowExecutionId);
                }
            }
        } catch (RuntimeException ignored) {
        }
        return workflowExecutionId;
    }

    /** Wire row. Jackson emits only these fields. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    record MetadataItem(
            String logId,
            String nodeId,
            String nodeName,
            String nodeType,
            String language,
            String status,
            Long durationMs,
            Integer exitCode,
            String failureKind,
            Boolean isRetry,
            boolean countable,
            String startedAt,
            String completedAt) {

        static MetadataItem from(SandboxLogCallback.SandboxLogRecord record) {
            boolean terminal = record.status() != null && (
                    "COMPLETED".equalsIgnoreCase(record.status())
                            || "FAILED".equalsIgnoreCase(record.status())
                            || "CANCELED".equalsIgnoreCase(record.status()));
            return new MetadataItem(
                    record.logId(), record.nodeId(), record.nodeName(), null, record.language(),
                    record.status(), record.durationMs(), record.exitCode(), record.failureKind(),
                    record.retry(), terminal, null, java.time.Instant.now().toString());
        }

        static MetadataItem started(SandboxLogCallback.SandboxStartRecord record) {
            return new MetadataItem(
                    record.logId(), record.nodeId(), record.nodeName(), null, record.language(),
                    "STARTED", null, null, null, null, false, java.time.Instant.now().toString(), null);
        }
    }
}
