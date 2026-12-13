package com.studioquack.sqs.maintenance;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CloudInitCustomDataShredderTest {

    @TempDir
    Path tmp;

    @Test
    void shredsBearerInOvfEnvAndDeletesInstancePickle() throws Exception {
        String bearer = "enrol-bearer-token-value";
        String script = "token=" + bearer + "\n";
        String xml = "<wa:CustomData>"
                + Base64.getEncoder().encodeToString(script.getBytes(StandardCharsets.UTF_8))
                + "</wa:CustomData>\n<note>" + bearer + "</note>";
        Path ovf = tmp.resolve("ovf-env.xml");
        Path pickle = tmp.resolve("obj.pkl");
        Files.writeString(ovf, xml);
        Files.write(pickle, new byte[] {1, 2, 3});

        int changed = new CloudInitCustomDataShredder().shred(bearer, ovf, pickle);

        String stored = Files.readString(ovf);
        assertEquals(2, changed);
        assertFalse(stored.contains(bearer));
        assertFalse(stored.contains(Base64.getEncoder().encodeToString(script.getBytes(StandardCharsets.UTF_8))));
        assertTrue(stored.contains("redacted"));
        assertFalse(Files.exists(pickle));
    }
}
