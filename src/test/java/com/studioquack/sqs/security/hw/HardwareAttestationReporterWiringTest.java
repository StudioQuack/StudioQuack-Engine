package com.studioquack.sqs.security.hw;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.channel.ChannelHttpClients;
import com.studioquack.sqs.channel.ChannelKemIkm;
import com.studioquack.sqs.channel.config.SqsChannelProperties;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.MapPropertySource;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.mock;

class HardwareAttestationReporterWiringTest {

    @Configuration
    static class TestDeps {
        @Bean
        SqsChannelProperties channelProperties() {
            return new SqsChannelProperties();
        }

        @Bean
        ChannelHttpClients channelHttpClients() {
            return mock(ChannelHttpClients.class);
        }

        @Bean
        ObjectMapper objectMapper() {
            return new ObjectMapper();
        }

        @Bean
        ChannelKemIkm channelKemIkm() {
            return new ChannelKemIkm();
        }
    }

    @Test
    void springInstantiatesReporterWhenChannelEnabled() {
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
            ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", Map.of(
                    "sqs.channel.enabled", "true",
                    "sqs.backend.base-url", "https://api.studioquack.com")));
            ctx.register(TestDeps.class, HardwareAttestationReporter.class);
            ctx.refresh();

            assertNotNull(ctx.getBean(HardwareAttestationReporter.class));
        }
    }
}
