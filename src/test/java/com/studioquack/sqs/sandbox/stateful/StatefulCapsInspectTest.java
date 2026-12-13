package com.studioquack.sqs.sandbox.stateful;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class StatefulCapsInspectTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void allZeroLabelIsUncapped() {
        assertEquals(StatefulCaps.uncapped(), StatefulCaps.fromLabelOrDefaults("0:0:0"));
    }

    @Test
    void zeroHostConfigStaysUncappedEvenWhenTheLabelClaimsACap() throws Exception {
        String json = """
                {"HostConfig":{"Memory":0,"NanoCpus":0},
                 "Config":{"Labels":{"%s":"1:512:1024"}}}
                """.formatted(StatefulCaps.CAPS_LABEL);
        assertEquals(StatefulCaps.uncapped(), StatefulCaps.fromInspectedContainer(mapper.readTree(json)));
    }

    @Test
    void missingHostConfigUsesTheLabel() throws Exception {
        String json = """
                {"Config":{"Labels":{"%s":"2:256:512"}}}
                """.formatted(StatefulCaps.CAPS_LABEL);
        assertEquals(new StatefulCaps(2, 256, 512, null),
                StatefulCaps.fromInspectedContainer(mapper.readTree(json)));
        assertEquals(StatefulCaps.defaults(), StatefulCaps.fromInspectedContainer(mapper.readTree("{}")));
    }
}
