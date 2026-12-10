package com.studioquack.sqs.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.channel.ChannelHttpClients;
import com.studioquack.sqs.channel.MockBackend;
import com.studioquack.sqs.channel.OutboundBaseHolder;
import com.studioquack.sqs.channel.config.SqsChannelProperties;
import com.studioquack.sqs.files.ClientFileStore;
import com.studioquack.sqs.runtime.SubProcessCompletionRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

class ChannelRunStatusCallbackLogsDurableTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String ENV_ID = "env-1";
    private static final String RUN_ID = "wx-durable";
    private static final String ENV_BASE = "/be/v1/sqvm/environments/" + ENV_ID;

    private static final ObjectProvider<SubProcessCompletionRegistry> NO_REGISTRY =
            new ObjectProvider<>() {
                @Override
                public SubProcessCompletionRegistry getObject() {
                    return null;
                }

                @Override
                public SubProcessCompletionRegistry getIfAvailable() {
                    return null;
                }
            };

    private static SqsChannelProperties props() {
        SqsChannelProperties props = new SqsChannelProperties();
        props.setEnvId(ENV_ID);
        props.setBearer("sqvm_bearer_cb");
        return props;
    }

    private ChannelRunStatusCallback newCallback(ClientFileStore files, RunLogModeRegistry modes, String baseUrl) {
        ChannelRunStatusCallback callback = new ChannelRunStatusCallback(props(), baseUrl,
                new ChannelHttpClients(null), MAPPER, NO_REGISTRY, new OutboundBaseHolder());
        ReflectionTestUtils.setField(callback, "clientFileStore", files);
        ReflectionTestUtils.setField(callback, "runLogModeRegistry", modes);
        return callback;
    }

    @Test
    void metadataOnlyRun_keepsRunScopedFilesUntilRetentionPurge() throws Exception {
        ClientFileStore files = mock(ClientFileStore.class);
        RunLogModeRegistry modes = new RunLogModeRegistry();
        modes.registerIfAbsent(RUN_ID, RunLogMode.METADATA_ONLY);
        try (MockBackend be = new MockBackend()) {
            be.stubJson(ENV_BASE + "/runs/" + RUN_ID + "/status", 200, "{}");

            newCallback(files, modes, be.baseUrl())
                    .report(RUN_ID, RunStatusCallback.Status.COMPLETED, "done", null, true);

            assertThat(be.countMatching("/status")).isEqualTo(1);
            verify(files, never()).deleteScope(ClientFileStore.SCOPE_RUN, RUN_ID);
        }
    }

    @Test
    void designerStreamRun_releasesRunScopedFilesWhenLogsDurableAndAcked() throws Exception {
        ClientFileStore files = mock(ClientFileStore.class);
        RunLogModeRegistry modes = new RunLogModeRegistry();
        modes.registerIfAbsent(RUN_ID, RunLogMode.DESIGNER_STREAM);
        try (MockBackend be = new MockBackend()) {
            be.stubJson(ENV_BASE + "/runs/" + RUN_ID + "/status", 200, "{}");

            newCallback(files, modes, be.baseUrl())
                    .report(RUN_ID, RunStatusCallback.Status.COMPLETED, "done", null, true);

            assertThat(be.countMatching("/status")).isEqualTo(1);
            verify(files).deleteScope(ClientFileStore.SCOPE_RUN, RUN_ID);
        }
    }

    @Test
    void designerStreamRun_keepsFilesWhenLogsNotDurable() throws Exception {
        ClientFileStore files = mock(ClientFileStore.class);
        RunLogModeRegistry modes = new RunLogModeRegistry();
        modes.registerIfAbsent(RUN_ID, RunLogMode.DESIGNER_STREAM);
        try (MockBackend be = new MockBackend()) {
            be.stubJson(ENV_BASE + "/runs/" + RUN_ID + "/status", 200, "{}");

            newCallback(files, modes, be.baseUrl())
                    .report(RUN_ID, RunStatusCallback.Status.COMPLETED, "done", null, false);

            assertThat(be.countMatching("/status")).isEqualTo(1);
            verify(files, never()).deleteScope(ClientFileStore.SCOPE_RUN, RUN_ID);
        }
    }
}
