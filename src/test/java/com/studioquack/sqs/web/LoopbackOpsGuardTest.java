package com.studioquack.sqs.web;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.mock.web.MockHttpServletRequest;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A browser tab on the operator's host is also a loopback caller; the ops guard must tell the
 * two apart without a session or CSRF token.
 */
class LoopbackOpsGuardTest {

    private static MockHttpServletRequest loopbackPost() {
        MockHttpServletRequest req = new MockHttpServletRequest("POST", "/sqs/v1/ops/local-uninstall");
        req.setRemoteAddr("127.0.0.1");
        return req;
    }

    @Test
    void operatorCurlWithHostOpTokenIsAdmitted(@TempDir Path tmp) throws Exception {
        String token = LoopbackOpsGuard.initHostOpToken(tmp, true);
        assertThat(LoopbackOpsGuard.hostOpTokenRequired()).isTrue();
        MockHttpServletRequest req = loopbackPost();
        req.addHeader(LoopbackOpsGuard.HOST_OP_HEADER, token);
        assertThat(LoopbackOpsGuard.rejectReason(req)).isEmpty();

        MockHttpServletRequest marker = loopbackPost();
        marker.addHeader(LoopbackOpsGuard.HOST_OP_HEADER, "1");
        assertThat(LoopbackOpsGuard.rejectReason(marker)).contains("invalid X-SQS-Host-Op token");
    }

    @Test
    void loopbackWithoutMarkerIsRefused() {
        assertThat(LoopbackOpsGuard.rejectReason(loopbackPost())).contains("missing X-SQS-Host-Op header");
    }

    @Test
    void browserOriginIsRefusedEvenWithMarker() {
        MockHttpServletRequest req = loopbackPost();
        req.addHeader(LoopbackOpsGuard.HOST_OP_HEADER, "1");
        req.addHeader("Origin", "https://evil.example");
        assertThat(LoopbackOpsGuard.rejectReason(req)).contains("browser-originated request refused");

        MockHttpServletRequest referer = loopbackPost();
        referer.addHeader(LoopbackOpsGuard.HOST_OP_HEADER, "1");
        referer.addHeader("Referer", "http://127.0.0.1:5173/");
        assertThat(LoopbackOpsGuard.rejectReason(referer)).contains("browser-originated request refused");
    }

    @Test
    void remoteCallerIsRefusedFirst() {
        MockHttpServletRequest req = loopbackPost();
        req.setRemoteAddr("10.0.0.7");
        req.addHeader(LoopbackOpsGuard.HOST_OP_HEADER, "1");
        assertThat(LoopbackOpsGuard.rejectReason(req)).contains("loopback-only");
    }

    @AfterEach
    void resetGuard() {
        LoopbackOpsGuard.resetForTests();
    }

    @Test
    void ipv6LoopbackIsLoopback(@TempDir Path tmp) throws Exception {
        String token = LoopbackOpsGuard.initHostOpToken(tmp, true);
        MockHttpServletRequest req = loopbackPost();
        req.setRemoteAddr("::1");
        req.addHeader(LoopbackOpsGuard.HOST_OP_HEADER, token);
        assertThat(LoopbackOpsGuard.rejectReason(req)).isEmpty();
    }

    @Test
    void requireTokenModeEnforcesGeneratedHostOpToken(@TempDir Path tmp)
            throws Exception {
        String token = LoopbackOpsGuard.initHostOpToken(tmp, true);
        assertThat(token).matches("[0-9a-f]{64}");
        assertThat(Files.readString(tmp.resolve("config/host-op.token")).trim()).isEqualTo(token);

        MockHttpServletRequest legacyUninstall = loopbackPost();
        legacyUninstall.addHeader(LoopbackOpsGuard.HOST_OP_HEADER, "1");
        assertThat(LoopbackOpsGuard.rejectReason(legacyUninstall)).contains("invalid X-SQS-Host-Op token");

        MockHttpServletRequest installerOnDestructive = new MockHttpServletRequest("POST", "/sqs/v1/ops/replaced");
        installerOnDestructive.setRemoteAddr("127.0.0.1");
        installerOnDestructive.addHeader(LoopbackOpsGuard.HOST_OP_HEADER, "installer");
        assertThat(LoopbackOpsGuard.rejectReason(installerOnDestructive)).contains("invalid X-SQS-Host-Op token");

        MockHttpServletRequest validUninstall = loopbackPost();
        validUninstall.addHeader(LoopbackOpsGuard.HOST_OP_HEADER, token);
        assertThat(LoopbackOpsGuard.rejectReason(validUninstall)).isEmpty();

        MockHttpServletRequest opsHealth = new MockHttpServletRequest("GET", "/sqs/v1/ops/health");
        opsHealth.setRemoteAddr("127.0.0.1");
        opsHealth.addHeader(LoopbackOpsGuard.HOST_OP_HEADER, "installer");
        assertThat(LoopbackOpsGuard.rejectReason(opsHealth)).contains("invalid X-SQS-Host-Op token");

        MockHttpServletRequest healthWithToken = new MockHttpServletRequest("GET", "/sqs/v1/ops/health");
        healthWithToken.setRemoteAddr("127.0.0.1");
        healthWithToken.addHeader(LoopbackOpsGuard.HOST_OP_HEADER, token);
        assertThat(LoopbackOpsGuard.rejectReason(healthWithToken)).isEmpty();

        LoopbackOpsGuard.initHostOpToken(tmp, false);
        assertThat(LoopbackOpsGuard.hostOpTokenRequired()).isFalse();
        MockHttpServletRequest markerWhenOptional = loopbackPost();
        markerWhenOptional.addHeader(LoopbackOpsGuard.HOST_OP_HEADER, "1");
        assertThat(LoopbackOpsGuard.rejectReason(markerWhenOptional)).contains("invalid X-SQS-Host-Op token");
    }

    @Test
    void nonLoopbackBindKeepsTokenRequired() {
        assertThat(LoopbackOpsGuard.isLoopbackBind("127.0.0.1")).isTrue();
        assertThat(LoopbackOpsGuard.isLoopbackBind("localhost")).isTrue();
        assertThat(LoopbackOpsGuard.isLoopbackBind("::1")).isTrue();
        assertThat(LoopbackOpsGuard.isLoopbackBind("[::1]")).isTrue();
        assertThat(LoopbackOpsGuard.isLoopbackBind("")).isTrue();
        assertThat(LoopbackOpsGuard.isLoopbackBind("0.0.0.0")).isFalse();
        assertThat(LoopbackOpsGuard.isLoopbackBind("192.0.2.10")).isFalse();
    }
}
