package com.studioquack.sqs.aimodel;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.channel.config.SqsChannelProperties;
import com.studioquack.sqs.execution.crypto.ContextKeyProvider;
import com.studioquack.sqs.secrets.OwnerOnlyFiles;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.Optional;

/**
 * AES-256-GCM sealed on-disk custody for the live {@link AiModelProviderConfig},
 * bound to this environment id via AAD so a copied file cannot be opened by another engine.
 */
@Slf4j
@Component
public class AiModelProviderStore {

    static final String AAD_PREFIX = "ai-model-provider";

    private static final int KEY_BYTES = 32;
    private static final int IV_BYTES = 12;
    private static final int TAG_BITS = 128;
    private static final SecureRandom RANDOM = new SecureRandom();

    private final ObjectMapper objectMapper;
    private final ContextKeyProvider keyProvider;
    private final String envId;
    private final Path file;

    public AiModelProviderStore(ObjectMapper objectMapper,
                                ContextKeyProvider keyProvider,
                                SqsChannelProperties channelProperties) {
        this.objectMapper = objectMapper;
        this.keyProvider = keyProvider;
        this.envId = channelProperties == null || channelProperties.getEnvId() == null
                ? "" : channelProperties.getEnvId().trim();
        Path dataDir = Path.of(channelProperties.getDataDir());
        this.file = dataDir.resolve("aimodel").resolve("provider.aesgcm");
    }

    /** True when the context key provider yields a 256-bit AES key. */
    public boolean custodyAvailable() {
        return resolveKey().isPresent();
    }

    /**
     * Seals {@code config} to {@link #path()} with owner-only permissions.
     * Clears the sealed file when {@code config} is null or unconfigured.
     */
    public void save(AiModelProviderConfig config) {
        if (config == null || !config.configured()) {
            clear();
            return;
        }
        Optional<SecretKeySpec> keyOpt = resolveKey();
        if (keyOpt.isEmpty()) {
            log.warn("ai-model-store: custody unavailable — skipping sealed persist for server='{}'",
                    config.server());
            return;
        }
        byte[] plaintext = null;
        try {
            plaintext = objectMapper.writeValueAsBytes(config);
            byte[] iv = new byte[IV_BYTES];
            RANDOM.nextBytes(iv);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, keyOpt.get(), new GCMParameterSpec(TAG_BITS, iv));
            cipher.updateAAD(aad());
            byte[] ct = cipher.doFinal(plaintext);

            byte[] wire = new byte[iv.length + ct.length];
            System.arraycopy(iv, 0, wire, 0, iv.length);
            System.arraycopy(ct, 0, wire, iv.length, ct.length);

            OwnerOnlyFiles.writeAtomic(file, wire);
            log.info("ai-model-store: sealed persist ok server='{}' hasKey={}",
                    config.server(), config.apiKey() != null && !config.apiKey().isBlank());
        } catch (Exception e) {
            log.warn("ai-model-store: failed to seal provider config to {} ({})", file, e.getMessage());
        } finally {
            if (plaintext != null) {
                Arrays.fill(plaintext, (byte) 0);
            }
        }
    }

    /**
     * Decrypts and parses the sealed provider config. Fails closed to empty when missing,
     * undecryptable, or unconfigured.
     */
    public Optional<AiModelProviderConfig> load() {
        Optional<SecretKeySpec> keyOpt = resolveKey();
        if (keyOpt.isEmpty()) {
            return Optional.empty();
        }
        byte[] plain = null;
        try {
            if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
                return Optional.empty();
            }
            byte[] wire = Files.readAllBytes(file);
            if (wire.length <= IV_BYTES) {
                log.warn("ai-model-store: sealed file {} too short ({} bytes) — ignoring",
                        file, wire.length);
                return Optional.empty();
            }
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, keyOpt.get(),
                    new GCMParameterSpec(TAG_BITS, wire, 0, IV_BYTES));
            cipher.updateAAD(aad());
            plain = cipher.doFinal(wire, IV_BYTES, wire.length - IV_BYTES);
            AiModelProviderConfig config = objectMapper.readValue(plain, AiModelProviderConfig.class);
            if (config == null || !config.configured()) {
                return Optional.empty();
            }
            return Optional.of(config);
        } catch (Exception e) {
            log.warn("ai-model-store: could not decrypt/parse {} ({}) — starting unconfigured",
                    file, e.getMessage());
            return Optional.empty();
        } finally {
            if (plain != null) {
                Arrays.fill(plain, (byte) 0);
            }
        }
    }

    /** Deletes the sealed provider file if present. */
    public void clear() {
        try {
            Files.deleteIfExists(file);
        } catch (Exception e) {
            log.warn("ai-model-store: clear failed for {} ({})", file, e.getMessage());
        }
    }

    /** Path of the sealed provider file. */
    public Path path() {
        return file;
    }

    private byte[] aad() {
        // Bind ciphertext to both custody purpose and this environment id.
        return (AAD_PREFIX + "\u0000" + envId).getBytes(StandardCharsets.UTF_8);
    }

    private Optional<SecretKeySpec> resolveKey() {
        if (keyProvider == null) {
            return Optional.empty();
        }
        String b64 = keyProvider.contextEncryptionKeyBase64();
        if (b64 == null || b64.isBlank()) {
            return Optional.empty();
        }
        try {
            byte[] raw = Base64.getDecoder().decode(b64.trim());
            if (raw.length == KEY_BYTES) {
                return Optional.of(new SecretKeySpec(raw, "AES"));
            }
            log.warn("ai-model-store: context key decoded to {} bytes (need 32 for AES-256) — custody unavailable",
                    raw.length);
            return Optional.empty();
        } catch (IllegalArgumentException e) {
            log.warn("ai-model-store: context key is not valid Base64 — custody unavailable");
            return Optional.empty();
        }
    }
}
