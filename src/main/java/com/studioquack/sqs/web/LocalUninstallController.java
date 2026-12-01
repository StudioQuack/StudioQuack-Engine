package com.studioquack.sqs.web;

import com.studioquack.sqs.maintenance.UninstallService;
import com.studioquack.sqs.maintenance.UninstallService.UninstallSummary;
import jakarta.annotation.PostConstruct;
import jakarta.servlet.http.HttpServletRequest;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;

/**
 * Localhost-only ops endpoint for the host uninstall script path
 * ({@code POST /sqs/v1/ops/local-uninstall}), guarded by {@link LoopbackOpsGuard} and
 * {@code <dataDir>/config/host-op.token}.
 */
@Slf4j
@RestController
@RequestMapping("/sqs/v1/ops")
public class LocalUninstallController {

    private final UninstallService uninstallService;
    private final String dataDir;
    private final boolean requireToken;
    private final String bindAddress;

    public LocalUninstallController(UninstallService uninstallService) {
        this(uninstallService, "./data", true, "127.0.0.1");
    }

    @Autowired
    public LocalUninstallController(
            UninstallService uninstallService,
            @Value("${SQS_DATA_DIR:./data}") String dataDir,
            @Value("${sqs.ops.require-token:true}") boolean requireToken,
            @Value("${server.address:127.0.0.1}") String bindAddress) {
        this.uninstallService = uninstallService;
        this.dataDir = (dataDir == null || dataDir.isBlank()) ? "./data" : dataDir.trim();
        this.requireToken = requireToken;
        this.bindAddress = (bindAddress == null || bindAddress.isBlank()) ? "127.0.0.1" : bindAddress.trim();
    }

    @PostConstruct
    void initOpsToken() {
        boolean loopbackBind = LoopbackOpsGuard.isLoopbackBind(bindAddress);
        boolean enforceToken = requireToken || !loopbackBind;
        if (!loopbackBind) {
            String shown = bindAddress.replace('\r', ' ').replace('\n', ' ');
            if (shown.length() > 80) {
                shown = shown.substring(0, 80);
            }
            log.warn("ops: local listener is not bound to loopback ({}); host-op token stays required", shown);
        }
        try {
            LoopbackOpsGuard.initHostOpToken(Path.of(dataDir), enforceToken);
        } catch (IOException e) {
            if (enforceToken) {
                throw new IllegalStateException("Failed to initialize required host-op.token under " + dataDir, e);
            }
            log.warn("ops: could not initialize host-op.token under {} ({}) — host ops stay refused",
                    dataDir, e.getMessage());
        }
    }

    @PostMapping("/local-uninstall")
    public ResponseEntity<?> localUninstall(@RequestBody(required = false) Map<String, Object> body,
                                            HttpServletRequest request) {
        Optional<String> rejected = LoopbackOpsGuard.rejectReason(request);
        if (rejected.isPresent()) {
            log.warn("ops.local-uninstall: rejected caller remoteAddr={} reason={}",
                    request.getRemoteAddr(), rejected.get());
            return ResponseEntity.status(HttpStatus.FORBIDDEN)
                    .body(Map.of("error", "local-uninstall: " + rejected.get()));
        }
        boolean removeDependencies = body != null && Boolean.TRUE.equals(body.get("removeDependencies"));
        UninstallSummary summary = uninstallService.purge(removeDependencies);
        return ResponseEntity.ok(Map.of(
                "purgedSecrets", summary.purgedSecrets(),
                "dependenciesRemoved", summary.dependenciesRemoved(),
                "reapedContainers", summary.reapedContainers(),
                "notes", summary.notes()));
    }
}
