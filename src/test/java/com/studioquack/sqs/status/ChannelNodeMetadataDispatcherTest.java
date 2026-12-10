package com.studioquack.sqs.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.channel.ChannelHttpClients;
import com.studioquack.sqs.channel.MockBackend;
import com.studioquack.sqs.channel.OutboundBaseHolder;
import com.studioquack.sqs.channel.config.SqsChannelProperties;
import com.studioquack.sqs.status.log.SandboxLogEntity;
import com.studioquack.sqs.status.log.SandboxLogRepository;
import com.studioquack.sqs.status.log.SandboxLogStore;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;

import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A non-designer run keeps the full sealed row locally and ships no payload bytes.
 */
class ChannelNodeMetadataDispatcherTest {

    @Test
    void metadataOnlyRunShipsNoPayloadWhileLocalRowKeepsIt() throws Exception {
        String secret = "SUPER_SECRET_STDOUT";
        SandboxLogRepository repository = mock(SandboxLogRepository.class);
        when(repository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        SandboxLogStore store = new SandboxLogStore(repository, new ObjectMapper());
        RunLogModeRegistry registry = new RunLogModeRegistry();
        registry.registerIfAbsent("run-1", RunLogMode.METADATA_ONLY);
        RecordingMirror mirror = new RecordingMirror();
        CompositeSandboxLogCallback composite = new CompositeSandboxLogCallback(
                providerOf(mirror), store, registry);

        SqsChannelProperties props = new SqsChannelProperties();
        props.setEnvId("env-1");
        props.setBearer("tok");
        try (MockBackend be = new MockBackend()) {
            String path = "/be/v1/sqvm/environments/env-1/runs/run-1/node-metadata/batch";
            be.stubJson(path, 200, "{\"ok\":true,\"mode\":\"METADATA_ONLY\"}");
            ChannelNodeMetadataDispatcher dispatcher = new ChannelNodeMetadataDispatcher(
                    props, be.baseUrl(), new ChannelHttpClients(null), new ObjectMapper(),
                    new OutboundBaseHolder());
            try {
                composite.setMetadataDispatcher(dispatcher);
                composite.report(new SandboxLogCallback.SandboxLogRecord(
                        "run-1", "node-1", "Step", "COMPLETED", 0, 12L, "python", "c1",
                        secret, "stderr-secret", "err",
                        Map.of("input", "phi-in"), Map.of("output", "phi-out"),
                        Map.of("applied", "phi"), null, "SCRIPT", null));

                assertThat(dispatcher.flush("run-1")).isTrue();
                org.mockito.ArgumentCaptor<SandboxLogEntity> saved =
                        org.mockito.ArgumentCaptor.forClass(SandboxLogEntity.class);
                org.mockito.Mockito.verify(repository).save(saved.capture());
                assertThat(saved.getValue().getStdout()).isEqualTo(secret);
                assertThat(saved.getValue().getInputJson()).contains("phi-in");

                assertThat(be.requests()).hasSize(1);
                String wire = be.requests().get(0).body();
                assertThat(wire).doesNotContain(secret);
                assertThat(wire).doesNotContain("phi-in");
                assertThat(wire).doesNotContain("phi-out");
                assertThat(wire).doesNotContain("stderr-secret");
                assertThat(wire).doesNotContain("\"stdout\"");
                assertThat(wire).doesNotContain("\"input\"");
                assertThat(wire).doesNotContain("\"stderr\"");
                assertThat(wire).doesNotContain("\"output\"");
                assertThat(wire).contains("\"completedAt\"");
                assertThat(mirror.reports).isEmpty();
            } finally {
                dispatcher.shutdown();
            }
        }
    }

    @Test
    void failedRecordFlushesImmediatelyWithoutWaitingForPeriodicTimer() throws Exception {
        SqsChannelProperties props = new SqsChannelProperties();
        props.setEnvId("env-1");
        props.setBearer("tok");
        try (MockBackend be = new MockBackend()) {
            String path = "/be/v1/sqvm/environments/env-1/runs/run-fail/node-metadata/batch";
            be.stubJson(path, 200, "{\"ok\":true,\"mode\":\"METADATA_ONLY\"}");
            ChannelNodeMetadataDispatcher dispatcher = new ChannelNodeMetadataDispatcher(
                    props, be.baseUrl(), new ChannelHttpClients(null), new ObjectMapper(),
                    new OutboundBaseHolder());
            try {
                dispatcher.offer(new SandboxLogCallback.SandboxLogRecord(
                        "run-fail", "node-1", "Step", "FAILED", 1, 10L, "python", "c1",
                        null, null, "boom", null, null, null, null, "SCRIPT", null).withLogId("slog-fail"));

                long deadline = System.currentTimeMillis() + 2_000L;
                while (be.requests().isEmpty() && System.currentTimeMillis() < deadline) {
                    Thread.sleep(25);
                }
                assertThat(be.requests()).hasSize(1);
                assertThat(be.requests().get(0).body()).contains("\"slog-fail\"");
            } finally {
                dispatcher.shutdown();
            }
        }
    }

    private static ObjectProvider<SandboxLogCallback> providerOf(SandboxLogCallback mirror) {
        return new ObjectProvider<>() {
            @Override
            public SandboxLogCallback getObject() {
                return mirror;
            }

            @Override
            public Stream<SandboxLogCallback> stream() {
                return Stream.of(mirror);
            }
        };
    }

    private static final class RecordingMirror implements SandboxLogCallback {
        private final java.util.List<SandboxLogRecord> reports = new java.util.concurrent.CopyOnWriteArrayList<>();

        @Override
        public void report(SandboxLogRecord record) {
            reports.add(record);
        }

        @Override
        public void reportStarted(SandboxStartRecord record) {
        }
    }
}
