package com.studioquack.sqs.status.log;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.files.ClientFileStore;
import com.studioquack.sqs.files.FileAccessScope;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Extracted from {@code ChannelSandboxLogCallback} so the live per-node mirror, the terminal BATCH
 * flush ({@code RunLogBatchFlusher}) and the on-demand pull ({@code RunLogsCommandHandler}) all
 * hydrate identically. Unresolvable handles pass through unchanged: a missing file must never
 * break a log.
 */
@Slf4j
@Component
public class SandboxLogFileHydrator {

    public static final int MAX_DEPTH = 32;
    public static final long MAX_SINGLE_FILE_HYDRATE_BYTES = 16L * 1024 * 1024;
    public static final long MAX_BATCH_HYDRATE_BYTES = 32L * 1024 * 1024;

    private static final ThreadLocal<AtomicLong> BATCH_BUDGET = new ThreadLocal<>();

    private final ObjectMapper mapper;
    private final ObjectProvider<ClientFileStore> clientFileStore;

    public SandboxLogFileHydrator(ObjectMapper mapper, ObjectProvider<ClientFileStore> clientFileStore) {
        this.mapper = mapper;
        this.clientFileStore = clientFileStore;
    }

    /** Builds a {@link FileAccessScope} for {@code workflowExecutionId} via the backing store. */
    public FileAccessScope buildAccessScope(String workflowExecutionId) {
        ClientFileStore store = clientFileStore == null ? null : clientFileStore.getIfAvailable();
        return store == null ? null : store.buildAccessScope(workflowExecutionId, null);
    }

    /** Binds a shared byte budget across multiple {@link #hydrate(Object)} calls in one batch/page. */
    public static <T> T withBatchBudget(long maxBytes, Supplier<T> action) {
        AtomicLong prev = BATCH_BUDGET.get();
        BATCH_BUDGET.set(new AtomicLong(Math.max(0L, maxBytes)));
        try {
            return action.get();
        } finally {
            if (prev == null) {
                BATCH_BUDGET.remove();
            } else {
                BATCH_BUDGET.set(prev);
            }
        }
    }

    /**
     * Returns a deep copy of {@code payload} with authorized {@code sq-file:} handles hydrated to
     * inline base64 within per-file (16 MiB) and per-batch (32 MiB) caps.
     */
    public Object hydrate(Object payload) {
        AtomicLong activeBudget = BATCH_BUDGET.get();
        AtomicLong budget = activeBudget != null ? activeBudget : new AtomicLong(MAX_BATCH_HYDRATE_BYTES);
        return hydrateScoped(payload, FileAccessScope.current(), budget);
    }

    /** Scoped, budget-bounded hydration. Never throws. */
    public Object hydrateScoped(Object payload, FileAccessScope scope, AtomicLong remainingBudget) {
        ClientFileStore store = clientFileStore == null ? null : clientFileStore.getIfAvailable();
        if (payload == null || store == null) {
            return payload;
        }
        AtomicLong budget = remainingBudget != null ? remainingBudget : new AtomicLong(MAX_BATCH_HYDRATE_BYTES);
        try {
            Object copy = mapper.convertValue(payload, Object.class);
            return hydrateNode(copy, store, scope, new HashSet<>(), budget, 0);
        } catch (Exception e) {
            log.debug("sandbox-log[hydrate]: file-data hydration skipped ({})", e.toString());
            return payload;
        }
    }

    @SuppressWarnings("unchecked")
    private Object hydrateNode(Object node,
                               ClientFileStore store,
                               FileAccessScope scope,
                               Set<String> activeRefs,
                               AtomicLong remainingBudget,
                               int depth) {
        if (node == null || depth > MAX_DEPTH) {
            return node;
        }
        if (node instanceof Map<?, ?> map) {
            Map<Object, Object> m = (Map<Object, Object>) map;
            Object spillRef = m.get("sqFileRef");
            if (spillRef instanceof String ref && ClientFileStore.isRef(ref)) {
                if (!activeRefs.add(ref)) {
                    return node;
                }
                try {
                    Optional<ClientFileStore.StoredFile> spilled = resolveRef(store, ref, scope);
                    if (spilled.isPresent()) {
                        byte[] content = spilled.get().content();
                        if (content != null
                                && content.length <= MAX_SINGLE_FILE_HYDRATE_BYTES
                                && tryConsumeBudget(remainingBudget, content.length)) {
                            try {
                                Object restored = mapper.readValue(content, Object.class);
                                return hydrateNode(restored, store, scope, activeRefs, remainingBudget, depth + 1);
                            } catch (Exception e) {
                                log.debug("sandbox-log[hydrate]: IO spill restore failed ({})", e.toString());
                            }
                        }
                    }
                    return node;
                } finally {
                    activeRefs.remove(ref);
                }
            }
            Object fileId = m.get("fileId");
            if (fileId instanceof String ref && ClientFileStore.isRef(ref)
                    && !m.containsKey("data") && !activeRefs.contains(ref)) {
                Optional<ClientFileStore.StoredFile> stored = resolveRef(store, ref, scope);
                if (stored.isPresent()) {
                    ClientFileStore.StoredFile file = stored.get();
                    byte[] content = file.content();
                    if (content != null
                            && content.length <= MAX_SINGLE_FILE_HYDRATE_BYTES
                            && tryConsumeBudget(remainingBudget, content.length)) {
                        m.put("data", Base64.getEncoder().encodeToString(content));
                        m.put("source", "base64");
                        if (m.get("name") == null && file.fileName() != null) {
                            m.put("name", file.fileName());
                        }
                        if (m.get("mime_type") == null && file.mimeType() != null) {
                            m.put("mime_type", file.mimeType());
                        }
                    }
                }
            }
            for (var entry : m.entrySet()) {
                Object replacement = hydrateNode(
                        entry.getValue(), store, scope, activeRefs, remainingBudget, depth + 1);
                if (replacement != entry.getValue()) {
                    entry.setValue(replacement);
                }
            }
            return m;
        } else if (node instanceof List<?> list) {
            List<Object> values = (List<Object>) list;
            for (int i = 0; i < values.size(); i++) {
                Object replacement = hydrateNode(
                        values.get(i), store, scope, activeRefs, remainingBudget, depth + 1);
                if (replacement != values.get(i)) {
                    values.set(i, replacement);
                }
            }
            return values;
        }
        return node;
    }

    private static Optional<ClientFileStore.StoredFile> resolveRef(ClientFileStore store,
                                                                   String ref,
                                                                   FileAccessScope scope) {
        return scope != null ? store.resolveScoped(ref, scope) : store.resolve(ref);
    }

    private static boolean tryConsumeBudget(AtomicLong remainingBudget, int bytes) {
        if (bytes < 0) {
            return false;
        }
        if (bytes == 0) {
            return true;
        }
        while (true) {
            long cur = remainingBudget.get();
            if (cur < bytes) {
                return false;
            }
            if (remainingBudget.compareAndSet(cur, cur - bytes)) {
                return true;
            }
        }
    }
}
