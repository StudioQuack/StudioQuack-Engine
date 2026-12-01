package com.studioquack.sqs.web;

import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import static org.assertj.core.api.Assertions.assertThat;

/** Host admission for the local listener. A missing Host is allowed only from loopback. */
class LoopbackHostFilterTest {

    private final LoopbackHostFilter filter = new LoopbackHostFilter();

    @Test
    void missingHostFromLoopbackIsAllowed() throws Exception {
        MockHttpServletRequest req = new MockHttpServletRequest("GET", "/sqs/v1/health");
        req.setRemoteAddr("127.0.0.1");
        MockFilterChain chain = new MockFilterChain();
        MockHttpServletResponse resp = new MockHttpServletResponse();

        filter.doFilter(req, resp, chain);

        assertThat(chain.getRequest()).isSameAs(req);
        assertThat(resp.getStatus()).isEqualTo(200);
    }

    @Test
    void missingHostFromForeignPeerIsRejected() throws Exception {
        MockHttpServletRequest req = new MockHttpServletRequest("GET", "/sqs/v1/health");
        req.setRemoteAddr("203.0.113.8");
        MockFilterChain chain = new MockFilterChain();
        MockHttpServletResponse resp = new MockHttpServletResponse();

        filter.doFilter(req, resp, chain);

        assertThat(chain.getRequest()).isNull();
        assertThat(resp.getStatus()).isEqualTo(400);
    }

    @Test
    void loopbackHostHeadersAreAllowed() throws Exception {
        assertThat(passed("localhost")).isTrue();
        assertThat(passed("localhost:9876")).isTrue();
        assertThat(passed("127.0.0.1")).isTrue();
        assertThat(passed("127.0.0.1:9876")).isTrue();
        assertThat(passed("[::1]")).isTrue();
        assertThat(passed("[::1]:9876")).isTrue();
    }

    @Test
    void foreignHostIsRejected() throws Exception {
        assertThat(passed("evil.example")).isFalse();
        assertThat(passed("evil.example:80")).isFalse();
        assertThat(passed("127.0.0.1.evil.example")).isFalse();
    }

    private boolean passed(String host) throws Exception {
        MockHttpServletRequest req = new MockHttpServletRequest("GET", "/sqs/v1/health");
        req.setRemoteAddr("127.0.0.1");
        req.addHeader("Host", host);
        MockFilterChain chain = new MockFilterChain();
        filter.doFilter(req, new MockHttpServletResponse(), chain);
        return chain.getRequest() != null;
    }
}
