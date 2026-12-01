package com.studioquack.sqs.web;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

/**
 * Rejects a Host whose host-part is not the loopback listener. A missing Host is
 * accepted only when the peer address is already loopback (unit tests often omit Host).
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class LoopbackHostFilter extends OncePerRequestFilter {

    static boolean allowedHostHeader(String hostHeader) {
        if (hostHeader == null) {
            return false;
        }
        String host = hostHeader.trim();
        if (host.isEmpty() || host.length() > 255 || host.indexOf(' ') >= 0) {
            return false;
        }
        String hostPart;
        if (host.charAt(0) == '[') {
            int end = host.indexOf(']');
            if (end < 1) {
                return false;
            }
            hostPart = host.substring(0, end + 1);
            String rest = host.substring(end + 1);
            if (!rest.isEmpty() && !isPortSuffix(rest)) {
                return false;
            }
        } else {
            int colon = host.indexOf(':');
            if (colon >= 0) {
                if (host.indexOf(':', colon + 1) >= 0) {
                    return false;
                }
                hostPart = host.substring(0, colon);
                if (!isPortSuffix(host.substring(colon))) {
                    return false;
                }
            } else {
                hostPart = host;
            }
        }
        return "127.0.0.1".equals(hostPart)
                || "localhost".equalsIgnoreCase(hostPart)
                || "[::1]".equals(hostPart);
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        String host = request.getHeader("Host");
        if (host == null) {
            if (LoopbackOpsGuard.isLoopback(request)) {
                filterChain.doFilter(request, response);
                return;
            }
            reject(response);
            return;
        }
        if (!allowedHostHeader(host)) {
            reject(response);
            return;
        }
        filterChain.doFilter(request, response);
    }

    private static void reject(HttpServletResponse response) throws IOException {
        response.setStatus(HttpServletResponse.SC_BAD_REQUEST);
        response.setContentType("text/plain;charset=UTF-8");
        response.getOutputStream().write("invalid host".getBytes(StandardCharsets.UTF_8));
    }

    private static boolean isPortSuffix(String rest) {
        if (rest.length() < 2 || rest.charAt(0) != ':') {
            return false;
        }
        String port = rest.substring(1);
        if (port.isEmpty() || port.length() > 5) {
            return false;
        }
        int value = 0;
        for (int i = 0; i < port.length(); i++) {
            char c = port.charAt(i);
            if (c < '0' || c > '9') {
                return false;
            }
            value = value * 10 + (c - '0');
        }
        return value <= 65535;
    }
}
