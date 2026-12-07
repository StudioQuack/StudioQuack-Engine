package com.studioquack.sqs.aimodel;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.channel.config.SqsChannelProperties;
import com.studioquack.sqs.execution.crypto.ContextKeyProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AiModelProviderStoreTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static ContextKeyProvider fixedKey() {
        byte[] raw = new byte[32];
        new SecureRandom().nextBytes(raw);
        String b64 = Base64.getEncoder().encodeToString(raw);
        return () -> b64;
    }

    private static SqsChannelProperties props(Path dir) {
        SqsChannelProperties p = new SqsChannelProperties();
        p.setDataDir(dir.toString());
        return p;
    }

    @Test
    void sealsAndRestoresProviderConfigWithoutPlaintextApiKey(@TempDir Path dir) throws Exception {
        ContextKeyProvider key = fixedKey();
        AiModelProviderStore store = new AiModelProviderStore(MAPPER, key, props(dir));
        AiModelProviderHolder writer = new AiModelProviderHolder(store);

        AiModelProviderConfig cfg = new AiModelProviderConfig(
                "http://127.0.0.1:1234", "sk-secret-value-12345",
                "/v1/chat/completions", "/v1/models", "/api/v1/models/load", "/api/v1/models/unload",
                null, null, "qwen2.5", "/api/v1/models", "model", null, null);
        writer.apply(cfg);

        assertTrue(Files.isRegularFile(store.path()));
        String rawOnDisk = new String(Files.readAllBytes(store.path()), StandardCharsets.ISO_8859_1);
        assertFalse(rawOnDisk.contains("sk-secret-value-12345"), "API key must never sit in plaintext on disk");

        // Fresh holder simulates daemon restart or rollback.
        AiModelProviderHolder restarted = new AiModelProviderHolder(store);
        assertTrue(restarted.restoreFromStore());
        assertEquals(cfg, restarted.current());
    }

    @Test
    void unconfiguredApplyClearsSealedFile(@TempDir Path dir) {
        AiModelProviderStore store = new AiModelProviderStore(MAPPER, fixedKey(), props(dir));
        AiModelProviderHolder holder = new AiModelProviderHolder(store);

        holder.apply(new AiModelProviderConfig(
                "http://127.0.0.1:11434", null, null, null, null, null, null, null, null));
        assertTrue(Files.isRegularFile(store.path()));

        holder.apply(AiModelProviderConfig.EMPTY);
        assertFalse(Files.exists(store.path()));
    }

    @Test
    void corruptCiphertextFailsClosedToEmpty(@TempDir Path dir) throws Exception {
        AiModelProviderStore store = new AiModelProviderStore(MAPPER, fixedKey(), props(dir));
        Files.createDirectories(store.path().getParent());
        Files.write(store.path(), "not-valid-gcm-ciphertext-bytes".getBytes(StandardCharsets.UTF_8));

        AiModelProviderHolder holder = new AiModelProviderHolder(store);
        assertFalse(holder.restoreFromStore());
        assertFalse(holder.current().configured());
    }
}
