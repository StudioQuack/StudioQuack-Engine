package com.studioquack.sqs.command;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.common.security.envelope.SecureEnvelope;
import com.studioquack.sqs.channel.EnvelopeClient;
import com.studioquack.sqs.channel.KemIkmStore;
import com.studioquack.sqs.channel.command.DaemonCommand;
import com.studioquack.sqs.channel.command.DaemonCommandHandler;
import com.studioquack.sqs.channel.command.DaemonCommandOutcome;
import com.studioquack.sqs.channel.config.SqsChannelProperties;
import com.studioquack.sqs.sandbox.stateful.OciCli;
import com.studioquack.sqs.sandbox.stateful.StatefulInstance;
import com.studioquack.sqs.sandbox.stateful.StatefulInstanceManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;

/**
 * Handles the BE-pushed {@code stateful-instance-put-file} command: unseals the envelope (AAD
 * {@code bespoke-put-file}), verifies size + SHA-256, and writes the file into the running stateful container
 * under {@code /data/sq-bespoke/<templateId>/<name>} via {@code podman exec -i … base64 -d}. Wire contract:
 * payload: {envId, imageRef, instanceId, templateId, name, sizeBytes, sha256, content: SecureEnvelope JSON}
 * result: {name, sizeBytes, sha256} Never logs file bytes — metadata (templateId, name, sizeBytes, sha256)
 * only.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class StatefulInstancePutFileCommandHandler implements DaemonCommandHandler {

    /**
     * BE wire command type (matches the control plane).
     */
    public static final String TYPE = "stateful-instance-put-file";

    /**
     * SecureEnvelope AAD jobKey — must match BE {@code AAD_TAG_BESPOKE_PUT}.
     */
    public static final String AAD_BESPOKE_PUT = "bespoke-put-file";

    /**
     * Per-file ceiling (defence in depth; BE also enforces).
     */
    static final long MAX_BESPOKE_FILE_BYTES = 5L * 1024 * 1024;

    private static final Duration WRITE_TIMEOUT = Duration.ofSeconds(60);

    private final ObjectMapper objectMapper;
    private final StatefulInstanceManager manager;
    private final OciCli cli;
    private final SqsChannelProperties channel;

    /**
     * Daemon-bound custody for the persisted kemIkm. Field-injected so existing constructor call sites (unit
     * tests) stay untouched; a missing bean keeps the legacy plaintext-0600 behaviour.
     */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private org.springframework.beans.factory.ObjectProvider<com.studioquack.sqs.secrets.DaemonFileCustody>
            fileCustody;

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public DaemonCommandOutcome handle(DaemonCommand command) {
        JsonNode payload;
        try {
            payload = objectMapper.readTree(command.payload() == null ? "{}" : command.payload());
        } catch (Exception parse) {
            return DaemonCommandOutcome.failed(
                    "stateful-instance-put-file: malformed payload: " + message(parse));
        }

        final String envId;
        try {
            envId = CommandEnvGuard.resolveAndVerifyEnvId(
                    text(payload, "envId"), channel == null ? null : channel.getEnvId());
        } catch (IllegalArgumentException mismatch) {
            return DaemonCommandOutcome.failed(
                    "stateful-instance-put-file: " + mismatch.getMessage());
        }

        String instanceId = text(payload, "instanceId");
        String imageRef = text(payload, "imageRef");
        String templateIdRaw = text(payload, "templateId");
        String nameRaw = text(payload, "name");
        String sha256Claim = text(payload, "sha256");
        JsonNode contentNode = payload == null ? null : payload.get("content");

        if (instanceId == null || instanceId.isBlank()) {
            return DaemonCommandOutcome.failed(
                    "stateful-instance-put-file: payload missing 'instanceId'");
        }
        if (StatefulInstance.isPlatformManagedInstance(instanceId, imageRef)) {
            return DaemonCommandOutcome.failed(
                    "stateful-instance-put-file: platform-managed instance refuses bespoke files");
        }
        if (templateIdRaw == null || templateIdRaw.isBlank()) {
            return DaemonCommandOutcome.failed(
                    "stateful-instance-put-file: payload missing 'templateId'");
        }
        if (nameRaw == null || nameRaw.isBlank()) {
            return DaemonCommandOutcome.failed(
                    "stateful-instance-put-file: payload missing 'name'");
        }
        if (contentNode == null || contentNode.isNull() || !contentNode.isObject()) {
            return DaemonCommandOutcome.failed(
                    "stateful-instance-put-file: payload missing 'content' object");
        }
        if (sha256Claim == null || sha256Claim.isBlank()) {
            return DaemonCommandOutcome.failed(
                    "stateful-instance-put-file: payload missing 'sha256'");
        }
        if (payload.path("sizeBytes").isMissingNode() || payload.path("sizeBytes").isNull()) {
            return DaemonCommandOutcome.failed(
                    "stateful-instance-put-file: payload missing 'sizeBytes'");
        }
        long sizeBytes = payload.path("sizeBytes").asLong(-1L);
        if (sizeBytes < 0) {
            return DaemonCommandOutcome.failed(
                    "stateful-instance-put-file: invalid sizeBytes");
        }
        if (sizeBytes > MAX_BESPOKE_FILE_BYTES) {
            return DaemonCommandOutcome.failed(
                    "stateful-instance-put-file: sizeBytes exceeds " + MAX_BESPOKE_FILE_BYTES);
        }

        final String templateId;
        final String name;
        try {
            templateId = BespokeFilePaths.requireTemplateId(templateIdRaw);
            name = BespokeFilePaths.requireBasename(nameRaw);
        } catch (IllegalArgumentException bad) {
            return DaemonCommandOutcome.failed("stateful-instance-put-file: " + bad.getMessage());
        }

        return manager.byInstanceId(instanceId)
                .map(inst -> putFile(envId, inst, templateId, name, sizeBytes, sha256Claim.trim(), contentNode))
                .orElseGet(() -> DaemonCommandOutcome.failed(
                        "stateful-instance-put-file: unknown instanceId " + instanceId));
    }

    private DaemonCommandOutcome putFile(String envId, StatefulInstance inst,
                                         String templateId, String name,
                                         long sizeBytes, String sha256Claim,
                                         JsonNode contentNode) {
        if (!inst.isRunning()) {
            return DaemonCommandOutcome.failed(
                    "stateful-instance-put-file: instance is not running (status="
                            + inst.status() + ")");
        }
        if (inst.isPlatformManaged() || BespokeFilePaths.isPlatformManaged(inst)) {
            return DaemonCommandOutcome.failed(
                    "stateful-instance-put-file: platform-managed instance refuses bespoke files");
        }
        if (!cli.available()) {
            return DaemonCommandOutcome.failed(
                    "stateful-instance-put-file: container runtime unavailable");
        }

        byte[] rawBytes;
        try {
            rawBytes = unsealContent(envId, contentNode);
        } catch (Exception e) {
            return DaemonCommandOutcome.failed(
                    "stateful-instance-put-file: could not open content envelope: " + message(e));
        }

        if (rawBytes.length != sizeBytes) {
            return DaemonCommandOutcome.failed(
                    "stateful-instance-put-file: decrypted size does not match sizeBytes");
        }
        String actualSha;
        try {
            actualSha = HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(rawBytes));
        } catch (Exception e) {
            return DaemonCommandOutcome.failed(
                    "stateful-instance-put-file: sha256 compute failed: " + message(e));
        }
        if (!actualSha.equalsIgnoreCase(sha256Claim)) {
            return DaemonCommandOutcome.failed(
                    "stateful-instance-put-file: sha256 mismatch");
        }
        // Canonical lowercase hex in the success result.
        String sha256 = actualSha.toLowerCase(java.util.Locale.ROOT);

        String dir = BespokeFilePaths.containerDir(templateId);
        String path = BespokeFilePaths.containerPath(templateId, name);
        String qDir = BespokeFilePaths.shSingleQuote(dir);
        String qPath = BespokeFilePaths.shSingleQuote(path);
        String script = bespokePutScript(qDir, qPath, rawBytes.length);
        List<String> argv = List.of(
                cli.cliPath(), "exec", "-i", inst.containerName(),
                "sh", "-c", script);
        byte[] stdin = Base64.getEncoder().encode(rawBytes);

        OciCli.Result r = cli.run(argv, stdin, WRITE_TIMEOUT);
        if (r.timedOut() || r.exitCode() != 0) {
            String err = r.firstErrLine();
            if (err == null || err.isBlank()) {
                err = r.timedOut() ? "timed out" : ("exit=" + r.exitCode());
            }
            log.warn("stateful-instance-put-file failed templateId={} name={} sizeBytes={} sha256={}: {}",
                    templateId, name, sizeBytes, sha256, err);
            return DaemonCommandOutcome.failed("stateful-instance-put-file failed: " + err);
        }

        // Metadata only — never log content / raw bytes.
        log.info("bespoke put templateId={} name={} sizeBytes={} sha256={}",
                templateId, name, sizeBytes, sha256);
        try {
            var out = objectMapper.createObjectNode();
            out.put("name", name);
            out.put("sizeBytes", sizeBytes);
            out.put("sha256", sha256);
            return DaemonCommandOutcome.ok(objectMapper.writeValueAsString(out));
        } catch (Exception e) {
            return DaemonCommandOutcome.failed(
                    "stateful-instance-put-file: could not encode result: " + message(e));
        }
    }

    /**
     * Unseal {@code content} as a {@link SecureEnvelope} using the verified {@code envId}.
     */
    private byte[] unsealContent(String envId, JsonNode contentNode) throws Exception {
        SecureEnvelope envelope = objectMapper.treeToValue(contentNode, SecureEnvelope.class);
        // kemIkm when persisted; installer bearer only as legacy fallback.
        byte[] kemIkm = KemIkmStore.loadOrNull(Path.of(channel.getDataDir()),
                com.studioquack.sqs.secrets.DaemonFileCustody.resolveKemIkm(fileCustody, channel));
        EnvelopeClient envelopeClient = EnvelopeClient.preferKemIkm(
                envId, kemIkm, channel.getInstallerBearer(), objectMapper);
        return envelopeClient.open(envelope, AAD_BESPOKE_PUT);
    }

    /** Rejects symlink parents, removes any existing path, then enforces the instance caps. */
    private static String bespokePutScript(String qDir, String qPath, int incomingBytes) {
        return String.join("\n",
                "set -eu",
                "if [ -L /data ] || [ -L /data/sq-bespoke ] || [ -e " + qDir + " -a -L " + qDir + " ]; then",
                "  echo refusing symlink >&2",
                "  exit 1",
                "fi",
                "mkdir -p " + qDir,
                "if [ -L /data ] || [ -L /data/sq-bespoke ] || [ -L " + qDir + " ]; then",
                "  echo refusing symlink >&2",
                "  exit 1",
                "fi",
                "files=$(find /data/sq-bespoke -type f 2>/dev/null | wc -l | tr -d ' ')",
                "files=${files:-0}",
                "replacing=0",
                "if [ -f " + qPath + " ] && [ ! -L " + qPath + " ]; then replacing=1; fi",
                "if [ \"$replacing\" -eq 0 ] && [ \"$files\" -ge 128 ]; then",
                "  echo bespoke file cap exceeded >&2",
                "  exit 1",
                "fi",
                "bytes=$(find /data/sq-bespoke -type f -exec wc -c {} + 2>/dev/null | tail -n 1 | awk '{print $1}')",
                "bytes=${bytes:-0}",
                "case $bytes in ''|*[!0-9]*) bytes=0 ;; esac",
                "incoming=" + incomingBytes,
                "if [ \"$replacing\" -eq 1 ]; then",
                "  old=$(wc -c < " + qPath + " | tr -d ' ')",
                "  bytes=$((bytes - old))",
                "fi",
                "if [ $((bytes + incoming)) -gt 52428800 ]; then",
                "  echo bespoke byte cap exceeded >&2",
                "  exit 1",
                "fi",
                "rm -f " + qPath,
                "base64 -d > " + qPath);
    }

    private static String text(JsonNode node, String field) {
        JsonNode v = node == null ? null : node.get(field);
        return (v == null || v.isNull()) ? null : v.asText();
    }

    private static String message(Throwable t) {
        return t.getMessage() == null ? t.toString() : t.getMessage();
    }
}
