package com.studioquack.sqs.status;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.channel.ChannelHttp;
import com.studioquack.sqs.channel.ChannelHttpClients;
import com.studioquack.sqs.channel.config.SqsChannelProperties;
import com.studioquack.sqs.runtime.SubProcessCompletionRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.net.URLEncoder;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;

/**
 * {@link RunStatusCallback} that pushes the run-index status to the control plane over the secure
 * channel. Active only when {@code sqs.channel.enabled=true}; otherwise
 * {@link LoggingRunStatusCallback} is used so nothing dials a control plane.
 */
@Slf4j
@Component
@ConditionalOnProperty(prefix = "sqs.channel", name = "enabled", havingValue = "true")
public class ChannelRunStatusCallback implements RunStatusCallback {

    private final SqsChannelProperties props;
    private final String backendBaseUrl;
    private final ChannelHttpClients httpClients;
    private final ObjectMapper mapper;
    private final ObjectProvider<SubProcessCompletionRegistry> subProcessRegistry;
    private final com.studioquack.sqs.channel.OutboundBaseHolder outboundBaseHolder;

    @Autowired(required = false)
    private com.studioquack.sqs.files.ClientFileStore clientFileStore;

    @Autowired(required = false)
    private RunLogModeRegistry runLogModeRegistry;

    public ChannelRunStatusCallback(SqsChannelProperties props,
                                    @Value("${sqs.backend.base-url:}") String backendBaseUrl,
                                    ChannelHttpClients httpClients,
                                    ObjectMapper mapper,
                                    ObjectProvider<SubProcessCompletionRegistry> subProcessRegistry,
                                    com.studioquack.sqs.channel.OutboundBaseHolder outboundBaseHolder) {
        this.props = props;
        this.backendBaseUrl = backendBaseUrl;
        this.httpClients = httpClients;
        this.mapper = mapper;
        this.subProcessRegistry = subProcessRegistry;
        this.outboundBaseHolder = outboundBaseHolder;
    }

    @Override
    public void report(String workflowExecutionId, Status status, String detail) {
        report(workflowExecutionId, status, detail, null);
    }

    @Override
    public void report(String workflowExecutionId, Status status, String detail, String workflowId) {
        report(workflowExecutionId, status, detail, workflowId, true);
    }

    @Override
    public void report(String workflowExecutionId, Status status, String detail, String workflowId,
                       boolean logsDurable) {
        report(workflowExecutionId, status, detail, workflowId, logsDurable, null);
    }

    @Override
    public void report(String workflowExecutionId, Status status, String detail, String workflowId,
                       boolean logsDurable, String correlationKey) {
        if (workflowExecutionId == null || workflowExecutionId.isBlank() || status == null) {
            return;
        }
        if (isSubPiChild(workflowExecutionId)) {
            log.debug("run-status[channel]: skipping sub-PI child status wfe={} status={}",
                    workflowExecutionId, status);
            return;
        }
        if (backendBaseUrl == null || backendBaseUrl.isBlank()) {
            log.debug("run-status[channel]: no sqs.backend.base-url — skipping push for {}", workflowExecutionId);
            return;
        }
        boolean statusAcked = false;
        try {
            String url = outboundBaseHolder.currentEnvironmentBase(props.environmentBase(backendBaseUrl))
                    + "/runs/" + URLEncoder.encode(workflowExecutionId, StandardCharsets.UTF_8) + "/status";
            String body = mapper.writeValueAsString(new StatusBody(
                    workflowExecutionId, status.name(), detail, props.getAgentVersion(), Instant.now().toString(),
                    blankToNull(workflowId), blankToNull(correlationKey)));
            HttpResponse<String> resp = ChannelHttp.postJson(
                    httpClients.get(), url, props.getBearer(), body, Duration.ofSeconds(15));
            if (!ChannelHttp.isOk(resp.statusCode())) {
                log.warn("run-status[channel]: BE {} for workflowExecutionId={} status={} body={}",
                        resp.statusCode(), workflowExecutionId, status, ChannelHttp.trim(resp.body()));
            } else {
                statusAcked = true;
                log.debug("run-status[channel] workflowExecutionId={} status={} -> BE ok",
                        workflowExecutionId, status);
            }
        } catch (Exception ex) {
            log.warn("run-status[channel]: push failed for workflowExecutionId={} status={}: {}",
                    workflowExecutionId, status, ex.toString());
        }
        // Only reclaim RUN-scoped files immediately for Designer stream runs whose payloads are mirrored
        // to the control plane. Production (METADATA_ONLY) runs keep files locally until retention purges them.
        boolean designerStream = runLogModeRegistry != null && runLogModeRegistry.isDesignerStream(workflowExecutionId);
        if (designerStream && isTerminal(status) && logsDurable && statusAcked) {
            releaseRunFiles(workflowExecutionId);
        }
    }

    private boolean isSubPiChild(String workflowExecutionId) {
        try {
            SubProcessCompletionRegistry registry = subProcessRegistry.getIfAvailable();
            return registry != null && registry.isSubPiChild(workflowExecutionId);
        } catch (RuntimeException ignored) {
            return false;
        }
    }

    private void releaseRunFiles(String workflowExecutionId) {
        if (clientFileStore == null || workflowExecutionId == null || workflowExecutionId.isBlank()) {
            return;
        }
        try {
            clientFileStore.deleteScope(
                    com.studioquack.sqs.files.ClientFileStore.SCOPE_RUN, workflowExecutionId);
        } catch (Exception ex) {
            log.warn("run-status[channel]: file cleanup failed for workflowExecutionId={}: {}",
                    workflowExecutionId, ex.toString());
        }
    }

    private static boolean isTerminal(Status status) {
        return status == Status.COMPLETED || status == Status.FAILED || status == Status.CANCELED;
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value;
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    record StatusBody(String workflowExecutionId, String status, String detail, String agentVersion, String at,
                      String workflowId, String correlationKey) {
    }
}
