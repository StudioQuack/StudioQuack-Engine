package com.studioquack.sqs.security.hw;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.studioquack.common.security.envelope.DaemonAuthCredential;
import com.studioquack.sqs.channel.ChannelHttp;
import com.studioquack.sqs.channel.ChannelHttpClients;
import com.studioquack.sqs.channel.ChannelKemIkm;
import com.studioquack.sqs.channel.config.HttpsEndpointPolicy;
import com.studioquack.sqs.channel.config.SqsChannelProperties;
import com.studioquack.sqs.engine.update.DaemonUpdateService;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.io.InputStream;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Posts a hardware proof after the channel key is installed.
 * A missing control-plane route leaves the daemon running.
 */
@Slf4j
@Component
@ConditionalOnProperty(prefix = "sqs.channel", name = "enabled", havingValue = "true")
public class HardwareAttestationReporter {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    private final SqsChannelProperties props;
    private final String backendBaseUrl;
    private final ChannelHttpClients httpClients;
    private final ObjectMapper mapper;
    private final ObjectProvider<ChannelKemIkm> channelKemIkm;
    private final HardwareAttestationService attestation;
    private final ScheduledExecutorService scheduler;
    private volatile boolean attestedOnce;
    private volatile String cachedJarSha512;

    @Autowired
    public HardwareAttestationReporter(SqsChannelProperties props,
                                       @Value("${sqs.backend.base-url:}") String backendBaseUrl,
                                       ChannelHttpClients httpClients,
                                       ObjectMapper mapper,
                                       ObjectProvider<ChannelKemIkm> channelKemIkm) {
        this(props, backendBaseUrl, httpClients, mapper, channelKemIkm, new HardwareAttestationService(
                false,
                new LinuxTpmAttestationProvider(),
                new MacOsSecureEnclaveProvider(),
                new WindowsTpmPcpProvider(),
                new HardwareFingerprintProvider()));
    }

    HardwareAttestationReporter(SqsChannelProperties props,
                                String backendBaseUrl,
                                ChannelHttpClients httpClients,
                                ObjectMapper mapper,
                                ObjectProvider<ChannelKemIkm> channelKemIkm,
                                HardwareAttestationService attestation) {
        this.props = props;
        this.backendBaseUrl = backendBaseUrl;
        this.httpClients = httpClients;
        this.mapper = mapper;
        this.channelKemIkm = channelKemIkm;
        this.attestation = attestation;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "hw-attestation");
            thread.setDaemon(true);
            return thread;
        });
        this.scheduler.schedule(this::loop, 20, TimeUnit.SECONDS);
    }

    @PreDestroy
    void shutdown() {
        scheduler.shutdownNow();
    }

    private void loop() {
        long nextSeconds = 30;
        try {
            if (attestOnce()) {
                attestedOnce = true;
                nextSeconds = 900;
            }
        } catch (Throwable ex) {
            log.info("hardware attestation skipped: {}", ex.toString());
        }
        if (!scheduler.isShutdown()) {
            scheduler.schedule(this::loop, attestedOnce ? 900 : nextSeconds, TimeUnit.SECONDS);
        }
    }

    boolean attestOnce() {
        if (backendBaseUrl == null || backendBaseUrl.isBlank()) {
            return false;
        }
        if (HttpsEndpointPolicy.refusal(backendBaseUrl) != null) {
            return false;
        }
        ChannelKemIkm holder = channelKemIkm == null ? null : channelKemIkm.getIfAvailable();
        if (holder == null) {
            return false;
        }
        byte[] ikm = holder.ikmOrNull();
        if (ikm == null || ikm.length == 0 || holder.envId() == null || holder.envId().isBlank()) {
            return false;
        }
        try {
            String credential = DaemonAuthCredential.fromKemIkmV2(ikm, holder.envId());
            String base = props.environmentBase(backendBaseUrl);
            HttpResponse<String> challenge = ChannelHttp.postJson(
                    httpClients.get(), base + "/hw-attestation/challenge", credential, "{}", TIMEOUT);
            if (challenge.statusCode() == 404 || challenge.statusCode() == 503) {
                log.info("hardware attestation challenge unavailable status={}", challenge.statusCode());
                return false;
            }
            if (!ChannelHttp.isOk(challenge.statusCode())) {
                log.info("hardware attestation challenge refused status={}", challenge.statusCode());
                return false;
            }
            JsonNode node = mapper.readTree(challenge.body() == null ? "{}" : challenge.body());
            String challengeId = text(node, "challengeId");
            byte[] nonce = decodeNonce(text(node, "nonceB64"));
            if (challengeId == null || nonce == null) {
                return false;
            }
            HardwareAttestationService.HwWireProof proof = attestation.answer(
                    nonce, holder.envId(), ikm, jarSha512(), ikm, localSignals());
            ObjectNode body = mapper.createObjectNode();
            body.put("challengeId", challengeId);
            body.put("nonceB64", text(node, "nonceB64"));
            body.put("trustLevel", proof.trustLevel());
            body.put("akPubSha384", proof.akPubSha384());
            body.put("fingerprintHash", proof.fingerprintHash());
            body.put("pcrDigest", proof.pcrDigest());
            body.put("quoteB64", proof.quoteB64());
            body.put("proofB64", proof.proofB64());
            body.put("daemonJarSha512", proof.daemonJarSha512());
            HttpResponse<String> verified = ChannelHttp.postJson(
                    httpClients.get(), base + "/hw-attestation/verify", credential,
                    mapper.writeValueAsString(body), TIMEOUT);
            if (verified.statusCode() == 404 || verified.statusCode() == 503) {
                log.info("hardware attestation verify unavailable status={}", verified.statusCode());
                return false;
            }
            if (!ChannelHttp.isOk(verified.statusCode())) {
                log.info("hardware attestation verify refused status={}", verified.statusCode());
                return false;
            }
            log.info("hardware attestation accepted env={} trust={}", holder.envId(), proof.trustLevel());
            return true;
        } catch (Exception ex) {
            log.info("hardware attestation skipped: {}", ex.toString());
            return false;
        } finally {
            java.util.Arrays.fill(ikm, (byte) 0);
        }
    }

    private String jarSha512() {
        String cached = cachedJarSha512;
        if (cached != null) {
            return cached;
        }
        String computed = "dev";
        try {
            Path path = DaemonUpdateService.runningJar();
            if (Files.isRegularFile(path)) {
                MessageDigest digest = MessageDigest.getInstance("SHA-512");
                try (InputStream in = Files.newInputStream(path)) {
                    byte[] buf = new byte[64 * 1024];
                    int n;
                    while ((n = in.read(buf)) >= 0) {
                        if (n > 0) {
                            digest.update(buf, 0, n);
                        }
                    }
                }
                computed = HwBinding.hex(digest.digest());
            }
        } catch (Exception ex) {
            computed = "dev";
        }
        cachedJarSha512 = computed;
        return computed;
    }

    static List<String> localSignals() {
        List<String> signals = new ArrayList<>();
        readSignal(signals, Path.of("/etc/machine-id"));
        readSignal(signals, Path.of("/sys/class/dmi/id/product_uuid"));
        readSignal(signals, Path.of("/sys/class/dmi/id/board_serial"));
        String os = System.getProperty("os.name", "");
        if (!os.isBlank()) {
            signals.add("os:" + os);
        }
        return signals;
    }

    private static void readSignal(List<String> out, Path path) {
        try {
            if (!Files.isRegularFile(path)) {
                return;
            }
            String text = Files.readString(path).trim();
            if (text.isEmpty() || text.length() > 256) {
                return;
            }
            out.add(text);
        } catch (Exception ignored) {
            // A missing signal stays off the commitment.
        }
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || value.isNull()) {
            return null;
        }
        String text = value.asText("");
        return text.isBlank() ? null : text;
    }

    private static byte[] decodeNonce(String b64) {
        if (b64 == null) {
            return null;
        }
        try {
            byte[] raw = Base64.getUrlDecoder().decode(b64);
            return raw.length == 32 ? raw : null;
        } catch (IllegalArgumentException ex) {
            return null;
        }
    }
}
