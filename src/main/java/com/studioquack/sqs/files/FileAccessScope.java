package com.studioquack.sqs.files;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Authorization scope for {@link ClientFileStore#resolveScoped(Object, FileAccessScope)}.
 *
 * <p>Permits {@link ClientFileStore#SCOPE_RUN} handles belonging to {@code allowedRunIds}
 * (the active run and its parent/child sub-process family tree) and
 * {@link ClientFileStore#SCOPE_DEPLOY} handles belonging to {@code allowedWorkflowIds}
 * (the active workflow, any sub-workflows in the run family, and the base workflow id
 * when executing an ephemeral Designer draft).
 */
public record FileAccessScope(Set<String> allowedRunIds, Set<String> allowedWorkflowIds) {

    private static final String PROCESS_PREFIX = "Process_";
    private static final String DRAFT_DELIMITER = "__draft_";

    private static final ThreadLocal<FileAccessScope> CURRENT = new ThreadLocal<>();

    public FileAccessScope {
        allowedRunIds = normalizeRunIds(allowedRunIds);
        allowedWorkflowIds = normalizeWorkflowIds(allowedWorkflowIds);
    }

    public static FileAccessScope of(Collection<String> runIds, Collection<String> workflowIds) {
        return new FileAccessScope(
                runIds == null ? Set.of() : new LinkedHashSet<>(runIds),
                workflowIds == null ? Set.of() : new LinkedHashSet<>(workflowIds));
    }

    public static FileAccessScope ofSingle(String runId, String workflowId) {
        Set<String> runs = (runId == null || runId.isBlank()) ? Set.of() : Set.of(runId.trim());
        Set<String> workflows = (workflowId == null || workflowId.isBlank()) ? Set.of() : Set.of(workflowId.trim());
        return new FileAccessScope(runs, workflows);
    }

    /** Returns the thread-bound scope if one is active on the current thread, or {@code null}. */
    public static FileAccessScope current() {
        return CURRENT.get();
    }

    /** Executes {@code action} with {@code scope} bound on the current thread (restoring any prior scope). */
    public static <T> T withScope(FileAccessScope scope, Supplier<T> action) {
        if (scope == null) {
            return action.get();
        }
        FileAccessScope previous = CURRENT.get();
        CURRENT.set(scope);
        try {
            return action.get();
        } finally {
            if (previous == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(previous);
            }
        }
    }

    /** Executes {@code action} with {@code scope} bound on the current thread (restoring any prior scope). */
    public static void runWithScope(FileAccessScope scope, Runnable action) {
        withScope(scope, () -> {
            action.run();
            return null;
        });
    }

    public boolean allowsRun(String scopeKey) {
        return scopeKey != null && !scopeKey.isBlank() && allowedRunIds.contains(scopeKey.trim());
    }

    public boolean allowsDeploy(String scopeKey) {
        if (scopeKey == null || scopeKey.isBlank()) {
            return false;
        }
        String normalized = stripProcessPrefix(scopeKey.trim());
        return allowedWorkflowIds.contains(scopeKey.trim()) || allowedWorkflowIds.contains(normalized);
    }

    public boolean permits(String entityScope, String entityScopeKey) {
        if (ClientFileStore.SCOPE_RUN.equals(entityScope)) {
            return allowsRun(entityScopeKey);
        }
        if (ClientFileStore.SCOPE_DEPLOY.equals(entityScope)) {
            return allowsDeploy(entityScopeKey);
        }
        return false;
    }

    private static Set<String> normalizeRunIds(Set<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return Set.of();
        }
        Set<String> out = new LinkedHashSet<>();
        for (String r : raw) {
            if (r != null && !r.isBlank()) {
                out.add(r.trim());
            }
        }
        return Collections.unmodifiableSet(out);
    }

    private static Set<String> normalizeWorkflowIds(Set<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return Set.of();
        }
        Set<String> out = new LinkedHashSet<>();
        for (String wf : raw) {
            if (wf == null || wf.isBlank()) {
                continue;
            }
            String trimmed = wf.trim();
            out.add(trimmed);
            String stripped = stripProcessPrefix(trimmed);
            out.add(stripped);
            int draftIdx = stripped.indexOf(DRAFT_DELIMITER);
            if (draftIdx > 0) {
                out.add(stripped.substring(0, draftIdx));
            }
        }
        return Collections.unmodifiableSet(out);
    }

    private static String stripProcessPrefix(String wf) {
        return wf.startsWith(PROCESS_PREFIX) && wf.length() > PROCESS_PREFIX.length()
                ? wf.substring(PROCESS_PREFIX.length())
                : wf;
    }
}
