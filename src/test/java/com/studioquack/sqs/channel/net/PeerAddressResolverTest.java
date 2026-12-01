package com.studioquack.sqs.channel.net;

import com.studioquack.sqs.channel.wg.GrantedPeerDirectory;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Resolve a sibling by {@code env-<envId>} hostname from the local agent map. Offline or unknown
 * peers are empty (never a guessed address).
 */
class PeerAddressResolverTest {

    @Test
    void hostnameFor_prefixesOnce() {
        assertEquals("env-x", PeerAddressResolver.hostnameFor("x"));
        assertEquals("env-x", PeerAddressResolver.hostnameFor("env-x"));
        assertEquals("", PeerAddressResolver.hostnameFor(""));
        assertEquals("", PeerAddressResolver.hostnameFor(null));
    }

    @Test
    void onlinePeer_resolvesPrimaryIp() {
        FakeNetAgentClient agent = new FakeNetAgentClient()
                .addPeer("env-x", "100.64.0.20", true)
                .addPeer("env-offline", "100.64.0.21", false);
        PeerAddressResolver resolver = new PeerAddressResolver(agent);

        assertEquals("100.64.0.20", resolver.resolve("x").orElseThrow());
        assertEquals("100.64.0.20", resolver.resolve("env-x").orElseThrow());
    }

    @Test
    void offlinePeer_isEmpty() {
        FakeNetAgentClient agent = new FakeNetAgentClient()
                .addPeer("env-x", "100.64.0.20", false);
        PeerAddressResolver resolver = new PeerAddressResolver(agent);

        assertTrue(resolver.resolve("x").isEmpty(), "offline must not yield an address");
    }

    @Test
    void duplicateHostname_withoutANodeKey_isEmpty() {
        PeerAddressResolver resolver = new PeerAddressResolver(new FakeNetAgentClient()
                .withBackendState("Running")
                .addPeer("env-x", "100.64.0.20", false, "nodekey:stale")
                .addPeer("env-x", "100.64.0.33", true, "nodekey:live"));

        assertTrue(resolver.resolve("x").isEmpty());
    }

    @Test
    void expectedNodeKey_selectsThatPeerEvenWhenHostnamesCollide() {
        GrantedPeerDirectory granted = new GrantedPeerDirectory();
        granted.replace("default", List.of(new GrantedPeerDirectory.GrantedPeer(
                "x", "box", List.of("execute"), "nodekey:live")));
        PeerAddressResolver resolver = new PeerAddressResolver(new FakeNetAgentClient()
                .withBackendState("Running")
                .addPeer("env-x", "100.64.0.20", false, "nodekey:stale")
                .addPeer("env-other", "100.64.0.33", true, "nodekey:live"), granted);

        assertEquals("100.64.0.33", resolver.resolve("x").orElseThrow());
    }

    @Test
    void expectedNodeKey_doesNotAcceptAHostnameOnlyMatch() {
        GrantedPeerDirectory granted = new GrantedPeerDirectory();
        granted.replace("default", List.of(new GrantedPeerDirectory.GrantedPeer(
                "x", "box", List.of("execute"), "nodekey:expected")));
        PeerAddressResolver resolver = new PeerAddressResolver(new FakeNetAgentClient()
                .addPeer("env-x", "100.64.0.20", true, "nodekey:other"), granted);

        assertTrue(resolver.resolve("x").isEmpty());
    }

    @Test
    void unknownEnv_isEmpty() {
        FakeNetAgentClient agent = new FakeNetAgentClient()
                .addPeer("env-x", "100.64.0.20", true);
        PeerAddressResolver resolver = new PeerAddressResolver(agent);

        assertTrue(resolver.resolve("zzz").isEmpty());
        assertTrue(resolver.resolve(null).isEmpty());
    }

    @Test
    void noAgent_isEmpty() {
        PeerAddressResolver resolver = new PeerAddressResolver((NetAgentClient) null);
        assertTrue(resolver.resolve("x").isEmpty());
    }
}
