package com.studioquack.sqs.usertask;

import com.studioquack.common.dto.flow.NodeDto;
import com.studioquack.common.dto.flow.ParameterDto;
import com.studioquack.common.dto.flow.TemplateDto;
import com.studioquack.common.dto.webhook.WebhookKeyRefHelper;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class UserTaskIoOverrideTest {

    @Test
    void top_level_subject_and_message_override_values_and_a_later_blank_does_not_erase_them() {
        Map<String, Object> first = new LinkedHashMap<>();
        first.put("subject", "From the port");
        first.put("message", "Port body");
        first.put("values", new LinkedHashMap<>(Map.of(
                "order_id", "ORD-1", "subject", "Inside values", "message", "Inside message")));
        Map<String, Object> later = new LinkedHashMap<>();
        later.put("subject", "   ");
        later.put("message", "");
        later.put("values", Map.of("note", "keep"));

        Map<String, Object> input = Map.of(UserTaskIo.TASK_INPUT_PORT, List.of(first, later));

        assertEquals("From the port", UserTaskIo.inputText(input, UserTaskIo.SUBJECT_FIELD));
        assertEquals("Port body", UserTaskIo.inputText(input, UserTaskIo.MESSAGE_FIELD));
        Map<String, Object> values = UserTaskIo.values(input);
        assertEquals("ORD-1", values.get("order_id"));
        assertEquals("Inside values", values.get("subject"));
        assertEquals("keep", values.get("note"));
    }

    @Test
    void blank_or_non_string_text_falls_through_to_values_then_to_nothing() {
        Map<String, Object> blankTop = new LinkedHashMap<>();
        blankTop.put("subject", " ");
        blankTop.put("message", 12);
        blankTop.put("values", Map.of("subject", "From values", "message", "   "));
        Map<String, Object> input = Map.of(UserTaskIo.TASK_INPUT_PORT, blankTop);

        assertEquals("From values", UserTaskIo.inputText(input, UserTaskIo.SUBJECT_FIELD));
        assertNull(UserTaskIo.inputText(input, UserTaskIo.MESSAGE_FIELD));
        assertNull(UserTaskIo.inputText(Map.of(), UserTaskIo.SUBJECT_FIELD));
    }

    @Test
    void schema_filter_drop_restores_subject_and_message_without_dropping_values() {
        Map<String, Object> values = new LinkedHashMap<>();
        values.put("order_id", "ORD-9");
        values.put("subject", "Inside");
        Map<String, Object> full = new LinkedHashMap<>();
        full.put("subject", "Heading");
        full.put("message", "Body");
        full.put("values", values);
        Map<String, Object> filteredMessage = new LinkedHashMap<>();
        filteredMessage.put("values", values);
        Map<String, Object> restored = UserTaskIo.withApprovalText(
                Map.of(UserTaskIo.TASK_INPUT_PORT, full),
                Map.of(UserTaskIo.TASK_INPUT_PORT, filteredMessage));

        assertEquals("Heading", UserTaskIo.inputText(restored, UserTaskIo.SUBJECT_FIELD));
        assertEquals("Body", UserTaskIo.inputText(restored, UserTaskIo.MESSAGE_FIELD));
        assertEquals("ORD-9", UserTaskIo.values(restored).get("order_id"));
        assertEquals("Inside", UserTaskIo.values(restored).get("subject"));
    }

    @Test
    void webhook_key_ref_is_read_from_a_map_or_a_json_string() {
        NodeDto mapNode = nodeWithWebhookKey(WebhookKeyRefHelper.placeholder("whk_0123456789abcdef01234567"));
        NodeDto jsonNode = nodeWithWebhookKey("{\"$webhookKeyRef\":\"whk_abcdef0123456789abcdef01\"}");

        assertEquals("whk_0123456789abcdef01234567", UserTaskIo.webhookKeyRef(mapNode));
        assertEquals("whk_abcdef0123456789abcdef01", UserTaskIo.webhookKeyRef(jsonNode));
        assertNull(UserTaskIo.webhookKeyRef(nodeWithWebhookKey("not-a-ref")));
        assertNull(UserTaskIo.webhookKeyRef(null));
    }

    private static NodeDto nodeWithWebhookKey(Object value) {
        ParameterDto param = new ParameterDto();
        param.setShortCode("webhook_key");
        param.setValue(value);
        TemplateDto template = new TemplateDto();
        template.setBpmnType("duckbot.approval");
        template.setConfigurationParameters(new ArrayList<>(List.of(param)));
        NodeDto node = new NodeDto();
        node.setId("approveN");
        node.setData(template);
        return node;
    }
}
