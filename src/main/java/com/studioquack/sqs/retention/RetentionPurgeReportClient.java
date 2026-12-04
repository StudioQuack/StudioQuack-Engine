package com.studioquack.sqs.retention;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.studioquack.sqs.channel.ChannelHttp;
import com.studioquack.sqs.channel.ChannelHttpClients;
import com.studioquack.sqs.channel.config.SqsChannelProperties;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * Posts a count-only purge receipt to the control plane. Payloads never leave the engine.
 */
@Slf4j
@Component
public class RetentionPurgeReportClient {

    private static final Duration TIMEOUT = Duration.ofSeconds(15);

    private final ObjectProvider<ChannelHttpClients> httpClients;
    private final SqsChannelProperties channelProps;
    private final ObjectMapper mapper;
    private final String backendBaseUrl;

    public RetentionPurgeReportClient(ObjectProvider<ChannelHttpClients> httpClients,
                                      SqsChannelProperties channelProps,
                                      ObjectMapper mapper,
                                      @Value("${sqs.backend.base-url:}") String backendBaseUrl) {
        this.httpClients = httpClients;
        this.channelProps = channelProps;
        this.mapper = mapper;
        this.backendBaseUrl = backendBaseUrl;
    }

    public void reportPurged(String workflowId, String trigger, int purgedRunCount, String cutoffAt, String policyMode) {
        post(workflowId, trigger, purgedRunCount, cutoffAt, policyMode, "PURGED");
    }

    public void reportSkippedLegalHold(String workflowId, String trigger) {
        post(workflowId, trigger, 0, null, null, "SKIPPED_LEGAL_HOLD");
    }

    private void post(String workflowId, String trigger, int purgedRunCount, String cutoffAt,
                      String policyMode, String outcome) {
        ChannelHttpClients clients = httpClients.getIfAvailable();
        if (clients == null || backendBaseUrl == null || backendBaseUrl.isBlank()) {
            return;
        }
        String envId = channelProps.getEnvId();
        if (envId == null || envId.isBlank() || channelProps.getBearer() == null || channelProps.getBearer().isBlank()) {
            return;
        }
        try {
            ObjectNode body = mapper.createObjectNode();
            body.put("workflowId", workflowId == null ? "" : workflowId);
            body.put("trigger", trigger == null ? "" : trigger);
            body.put("purgedRunCount", purgedRunCount);
            if (cutoffAt != null) {
                body.put("cutoffAt", cutoffAt);
            }
            if (policyMode != null) {
                body.put("policyMode", policyMode);
            }
            body.put("outcome", outcome);
            String url = trim(backendBaseUrl) + "/be/v1/sqvm/environments/" + envId + "/retention/purge-report";
            HttpResponse<String> response = ChannelHttp.postJson(
                    clients.get(), url, channelProps.getBearer(), mapper.writeValueAsString(body), TIMEOUT);
            if (!ChannelHttp.isOk(response.statusCode())) {
                log.warn("retention report workflow={} outcome={} status={}", workflowId, outcome, response.statusCode());
            }
        } catch (Exception e) {
            log.warn("retention report workflow={} failed: {}", workflowId, e.toString());
        }
    }

    private static String trim(String base) {
        String value = base.trim();
        while (value.endsWith("/")) {
            value = value.substring(0, value.length() - 1);
        }
        return value;
    }
}
