package com.studioquack.sqs.channel.net;

import com.studioquack.sqs.channel.wg.GrantedPeerDirectory;
import com.studioquack.sqs.sandbox.reverse.NetworkRuleStore;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class NetHandshakeValidatorControlPlaneTest {

    @Test
    void absentListIsKeptAndBadEntriesFailClosed() {
        assertDoesNotThrow(() -> NetHandshakeValidator.validate(result(null)));
        assertDoesNotThrow(() -> NetHandshakeValidator.validate(result(
                List.of("100.64.0.10", "10.1.2.3", "fd7a:115c:a1e0::a"))));
        assertEquals("Error_MalformedHandshake",
                assertThrows(NetHandshakeException.class,
                        () -> NetHandshakeValidator.validate(result(List.of("0.0.0.0/0")))).errorCode());
        assertThrows(NetHandshakeException.class,
                () -> NetHandshakeValidator.validate(result(List.of())));
        assertThrows(NetHandshakeException.class,
                () -> NetHandshakeValidator.validate(result(List.of("1.2.3.4"))));
    }

    private static NetHandshakeResult result(List<String> ips) {
        String pem = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n";
        return new NetHandshakeResult(
                "cell-1", "https://control.example.com:443/", "mesh-auth-test-123-xyz",
                "env-64f1c2a3b4d5e6f708091a2b",
                List.of(new HubAddress("gw-1", "100.64.0.1", 5005)),
                Instant.now().plusSeconds(3600), "mesh.token.value", "AAAA",
                List.of(new GrantedPeerDirectory.GrantedPeer(
                        "64f1c2a3b4d5e6f708091a2c", "sibling", List.of("execute"))),
                pem, pem, "prod",
                List.of(new NetworkRuleStore.Rule("64f1c2a3b4d5e6f708091a2c", 5432)),
                List.of(new NetworkRuleStore.OutboundRule("64f1c2a3b4d5e6f708091a2c", 8443)),
                null, ips);
    }
}
