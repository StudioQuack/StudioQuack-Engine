package com.studioquack.sqs.command;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.channel.SqsChannelBootstrap;
import com.studioquack.sqs.channel.command.DaemonCommand;
import com.studioquack.sqs.channel.command.DaemonCommandHandler;
import com.studioquack.sqs.channel.command.DaemonCommandOutcome;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Server-pushed {@code net-reconnect} (replaces {@code wg-reconnect}): re-handshake / {@code up}.
 */
@Slf4j
@Component
public class NetReconnectCommandHandler implements DaemonCommandHandler {

    public static final String TYPE = "net-reconnect";

    private final ObjectProvider<SqsChannelBootstrap> channelBootstrap;
    private final ObjectMapper objectMapper;

    public NetReconnectCommandHandler(ObjectProvider<SqsChannelBootstrap> channelBootstrap) {
        this(channelBootstrap, new ObjectMapper());
    }

    @Autowired
    public NetReconnectCommandHandler(ObjectProvider<SqsChannelBootstrap> channelBootstrap,
                                      ObjectMapper objectMapper) {
        this.channelBootstrap = channelBootstrap;
        this.objectMapper = objectMapper != null ? objectMapper : new ObjectMapper();
    }

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public DaemonCommandOutcome handle(DaemonCommand command) {
        try {
            SqsChannelBootstrap bootstrap = channelBootstrap.getIfAvailable();
            if (bootstrap == null) {
                return DaemonCommandOutcome.failed("net-reconnect: secure channel is not enabled on this daemon");
            }
            bootstrap.retryNet();
            String lastError = bootstrap.netLastError();
            log.info("net-reconnect: accepted; watchdog kicked (lastError={})", lastError);
            Map<String, Object> out = new LinkedHashMap<>(2);
            out.put("reconnect", "requested");
            if (lastError != null) {
                out.put("previousError", lastError);
            }
            return DaemonCommandOutcome.ok(objectMapper.writeValueAsString(out));
        } catch (Exception e) {
            return DaemonCommandOutcome.failed("net-reconnect failed: "
                    + (e.getMessage() == null ? e.toString() : e.getMessage()));
        }
    }
}
