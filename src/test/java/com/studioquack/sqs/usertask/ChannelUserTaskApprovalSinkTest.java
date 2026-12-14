package com.studioquack.sqs.usertask;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.channel.ChannelHttpClients;
import com.studioquack.sqs.channel.MockBackend;
import com.studioquack.sqs.channel.OutboundBaseHolder;
import com.studioquack.sqs.channel.config.SqsChannelProperties;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ChannelUserTaskApprovalSinkTest {

    @Test
    void duckbot_approval_posts_to_duckbot_approvals_and_user_task_posts_to_user_tasks() throws Exception {
        try (MockBackend be = new MockBackend()) {
            String envBase = "/be/v1/sqvm/environments/env-1";
            be.stubJson(envBase + "/duckbot-approvals", 200, "{\"outcome\":\"OPENED\"}");
            be.stubJson(envBase + "/user-tasks", 200, "{\"outcome\":\"OPENED\"}");
            ChannelUserTaskApprovalSink sink = sink(be);

            assertEquals(UserTaskApprovalSink.Outcome.ACCEPTED, sink.open(Map.of(
                    "taskId", "duck-1", "bpmnType", "duckbot.approval")));
            assertEquals(UserTaskApprovalSink.Outcome.ACCEPTED, sink.open(Map.of(
                    "taskId", "user-1", "bpmnType", "user.task")));

            MockBackend.Recorded duckbot = be.firstMatching("/duckbot-approvals");
            MockBackend.Recorded user = be.firstMatching("/user-tasks");
            assertNotNull(duckbot);
            assertNotNull(user);
            assertEquals("POST", duckbot.method());
            assertTrue(duckbot.path().endsWith("/duckbot-approvals"));
            assertTrue(user.path().endsWith("/user-tasks"));
            assertTrue(duckbot.body().contains("\"bpmnType\":\"duckbot.approval\""));
            assertEquals(1, be.countMatching("/duckbot-approvals"));
            assertEquals(1, be.countMatching("/user-tasks"));
        }
    }

    private static ChannelUserTaskApprovalSink sink(MockBackend be) {
        SqsChannelProperties props = new SqsChannelProperties();
        props.setEnvId("env-1");
        props.setBearer("bearer");
        return new ChannelUserTaskApprovalSink(props, be.baseUrl(), new ChannelHttpClients(null),
                new ObjectMapper(), new OutboundBaseHolder());
    }
}
