package com.studioquack.sqs.aimodel;

import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The single, live source of truth for this daemon's AI-model provider connection. Restores the
 * last sealed config at boot when available; a pushed {@code set-ai-model} command swaps it live
 * and persists it under daemon-bound sealed custody.
 */
@Slf4j
@Component
public class AiModelProviderHolder {

    private final AtomicReference<AiModelProviderConfig> current =
            new AtomicReference<>(AiModelProviderConfig.EMPTY);
    private final AiModelProviderStore providerStore;

    public AiModelProviderHolder() {
        this((AiModelProviderStore) null);
    }

    AiModelProviderHolder(AiModelProviderStore providerStore) {
        this.providerStore = providerStore;
    }

    @Autowired
    public AiModelProviderHolder(ObjectProvider<AiModelProviderStore> providerStoreProvider) {
        this(providerStoreProvider == null ? null : providerStoreProvider.getIfAvailable());
    }

    /** The live provider config (never null; EMPTY until restored or pushed). */
    public AiModelProviderConfig current() {
        return current.get();
    }

    /** Replace the live provider config with a pushed one (null ignored) and seal it to disk. */
    public synchronized void apply(AiModelProviderConfig config) {
        if (config == null) {
            log.warn("ai-model: ignoring null provider config; keeping current");
            return;
        }
        current.set(config);
        if (providerStore != null) {
            providerStore.save(config);
        }
        // Never log the API key; only log whether one is present.
        log.info("ai-model: applied provider config server='{}' hasKey={}",
                config.server(), config.apiKey() != null && !config.apiKey().isBlank());
    }

    @PostConstruct
    void restorePersistedConfig() {
        restoreFromStore();
    }

    /** Restores a sealed provider config into memory without re-saving. */
    public synchronized boolean restoreFromStore() {
        if (providerStore == null) {
            return false;
        }
        Optional<AiModelProviderConfig> loaded = providerStore.load();
        if (loaded.isEmpty()) {
            return false;
        }
        AiModelProviderConfig config = loaded.get();
        // Refuse a persisted config whose endpoints violate the active dial guard.
        if (config.configured()) {
            for (String url : new String[]{config.modelsUrl(), config.chatUrl(), config.loadUrl(),
                    config.unloadUrl(), config.downloadUrl(), config.downloadStatusUrl()}) {
                String blocked = ProviderDialGuard.refusalIfPresent(url);
                if (blocked != null) {
                    log.warn("ai-model: refusing restored provider config ({})", blocked);
                    return false;
                }
            }
        }
        current.set(config);
        // Never log the API key; only log whether one is present.
        log.info("ai-model: restored sealed provider config server='{}' hasKey={}",
                config.server(), config.apiKey() != null && !config.apiKey().isBlank());
        return true;
    }
}
