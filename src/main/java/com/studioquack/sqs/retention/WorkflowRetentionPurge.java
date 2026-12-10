package com.studioquack.sqs.retention;

import com.studioquack.sqs.command.store.DeployedDefinitionEntity;
import com.studioquack.sqs.command.store.DeployedDefinitionRepository;
import com.studioquack.sqs.engine.SqsEngine;
import com.studioquack.sqs.execution.store.SubPiInvocationRepository;
import com.studioquack.sqs.files.ClientFileStore;
import com.studioquack.sqs.runtime.SubProcessCompletionRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Deletes finished-run logs for each workflow once that workflow's retention window (clamped to the
 * engine's maximum retention ceiling when finite) has elapsed. On engines with a finite ceiling,
 * finished runs belonging to unregistered, undeployed, or ephemeral workflows are also purged once
 * older than the ceiling. Live or parked runs are never deleted.
 */
@Slf4j
@Component
public class WorkflowRetentionPurge {

    static final int DELETE_BATCH = 500;
    private static final int ORPHAN_HISTORY_LIMIT = 2_000;

    private final ExecutionHistoryRetentionRepository retentionRepository;
    private final SqsEngine sqsEngine;
    private final int defaultRetentionDays;
    private final boolean engineDefaultUnlimited;
    private final int maxRetentionDays;

    @Autowired(required = false)
    private DeployedDefinitionRepository deployedDefinitionRepository;

    @Autowired(required = false)
    private PurgedRunTombstoneRepository tombstoneRepository;

    @Autowired(required = false)
    private JdbcTemplate jdbc;

    @Autowired(required = false)
    private com.studioquack.sqs.status.log.SandboxLogRetentionRepository sandboxLogRetentionRepository;

    @Autowired(required = false)
    private SubPiInvocationRepository subPiInvocationRepository;

    @Autowired(required = false)
    private com.studioquack.sqs.execution.store.OperatorInputOverrideRepository operatorInputOverrideRepository;

    @Autowired(required = false)
    private ActivitiHistoryRetentionRepository activitiHistoryRetentionRepository;

    @Autowired(required = false)
    private ClientFileStore clientFileStore;

    @Autowired(required = false)
    private SubProcessCompletionRegistry subProcessCompletionRegistry;

    @Autowired(required = false)
    private PlatformTransactionManager transactionManager;

    @Autowired(required = false)
    private RetentionPurgeReportClient reportClient;

    public WorkflowRetentionPurge(ExecutionHistoryRetentionRepository retentionRepository,
                                  SqsEngine sqsEngine,
                                  int defaultRetentionDays,
                                  boolean engineDefaultUnlimited) {
        this(retentionRepository, sqsEngine, defaultRetentionDays, engineDefaultUnlimited,
                engineDefaultUnlimited ? -1 : defaultRetentionDays);
    }

    @Autowired
    public WorkflowRetentionPurge(ExecutionHistoryRetentionRepository retentionRepository,
                                  SqsEngine sqsEngine,
                                  @Value("${sqs.log-retention.default-days:30}") int defaultRetentionDays,
                                  @Value("${sqs.log-retention.engine-default-unlimited:false}") boolean engineDefaultUnlimited,
                                  @Value("${sqs.log-retention.max-days:30}") int maxRetentionDays) {
        this.retentionRepository = retentionRepository;
        this.sqsEngine = sqsEngine;
        this.defaultRetentionDays = defaultRetentionDays;
        this.engineDefaultUnlimited = engineDefaultUnlimited;
        this.maxRetentionDays = maxRetentionDays;
    }

    public int sweep() {
        int total = 0;
        Set<String> legalHoldWorkflowIds = new HashSet<>();
        if (deployedDefinitionRepository != null) {
            for (DeployedDefinitionEntity def : deployedDefinitionRepository.findAll()) {
                if (def == null || def.getWorkflowId() == null) {
                    continue;
                }
                if (Boolean.TRUE.equals(def.getLegalHoldActive())) {
                    legalHoldWorkflowIds.add(def.getWorkflowId());
                }
                try {
                    total += purge(def.getWorkflowId(), "SCHEDULED");
                } catch (RuntimeException e) {
                    log.warn("log-retention[SCHEDULED]: workflow {} failed: {}", def.getWorkflowId(), e.toString());
                }
            }
        }
        // Engines with a finite ceiling sweep finished runs of undeployed, ephemeral, or probe workflows too.
        if (maxRetentionDays > 0) {
            try {
                total += sweepUnregisteredRuns(legalHoldWorkflowIds, "SCHEDULED");
            } catch (RuntimeException e) {
                log.warn("log-retention[SCHEDULED]: unregistered run sweep failed: {}", e.toString());
            }
        }
        return total;
    }

    public int purge(String workflowId, String trigger) {
        if (workflowId == null || workflowId.isBlank() || deployedDefinitionRepository == null) {
            return 0;
        }
        DeployedDefinitionEntity def = deployedDefinitionRepository.findById(workflowId).orElse(null);
        if (def == null) {
            return 0;
        }
        if (Boolean.TRUE.equals(def.getLegalHoldActive())) {
            if (reportClient != null) {
                reportClient.reportSkippedLegalHold(workflowId, trigger);
            }
            log.info("log-retention[{}]: workflow {} skipped because a legal hold is active", trigger, workflowId);
            return 0;
        }
        Instant cutoff = resolveCutoff(def);
        if (cutoff == null) {
            return 0;
        }
        List<String> candidates = retentionRepository.findDistinctWorkflowExecutionIdsByWorkflowId(workflowId);
        if (candidates == null || candidates.isEmpty()) {
            return 0;
        }
        Date cutoffDate = Date.from(cutoff);
        List<String> purgeable = new ArrayList<>();
        for (String runId : candidates) {
            if (runId == null || runId.isBlank() || unsafe(runId, cutoffDate)) {
                continue;
            }
            purgeable.add(runId);
        }
        if (purgeable.isEmpty()) {
            return 0;
        }
        boolean includeHistory = def.getIncludeActivitiHistory() == null || Boolean.TRUE.equals(def.getIncludeActivitiHistory());
        int deleted = deleteRunBatch(purgeable, includeHistory, trigger);
        String policyMode = def.getRetentionMode() == null ? "UNLIMITED" : def.getRetentionMode();
        String summary = policyMode + ":" + def.getRetentionValue() + ":" + trigger;
        writeTombstones(def.getWorkflowId(), policyMode, summary, purgeable, trigger);
        if (reportClient != null) {
            reportClient.reportPurged(workflowId, trigger, purgeable.size(), cutoff.toString(), policyMode);
        }
        log.info("log-retention[{}]: workflow {} purged {} finished run(s)", trigger, workflowId, purgeable.size());
        return deleted;
    }

    /**
     * Purges finished runs older than {@code maxRetentionDays} that were not covered by a deployed
     * workflow row (undeployed workflows, ephemeral drafts, or orphaned sandbox/history rows).
     */
    int sweepUnregisteredRuns(Set<String> legalHoldWorkflowIds, String trigger) {
        if (maxRetentionDays <= 0) {
            return 0;
        }
        Instant cutoff = Instant.now().minus(Duration.ofDays(maxRetentionDays));
        OffsetDateTime cutoffAt = OffsetDateTime.now().minusDays(maxRetentionDays);
        Date cutoffDate = Date.from(cutoff);

        Set<String> candidateRuns = new LinkedHashSet<>();
        List<String> ctxCandidates = inNewTx(() ->
                retentionRepository.findDistinctWorkflowExecutionIdsCreatedBefore(cutoffAt));
        if (ctxCandidates != null) {
            candidateRuns.addAll(ctxCandidates);
        }
        if (sandboxLogRetentionRepository != null) {
            List<String> sbCandidates = inNewTx(() ->
                    sandboxLogRetentionRepository.findDistinctWorkflowExecutionIdsCreatedBefore(cutoffAt));
            if (sbCandidates != null) {
                candidateRuns.addAll(sbCandidates);
            }
        }

        int deleted = 0;
        if (!candidateRuns.isEmpty()) {
            Set<String> heldRuns = resolveLegalHoldRuns(legalHoldWorkflowIds);
            List<String> purgeable = new ArrayList<>();
            for (String runId : candidateRuns) {
                if (runId == null || runId.isBlank() || heldRuns.contains(runId) || unsafe(runId, cutoffDate)) {
                    continue;
                }
                purgeable.add(runId);
            }
            if (!purgeable.isEmpty()) {
                deleted = deleteRunBatch(purgeable, true, trigger);
                writeTombstones(null, "ENGINE_MAX_DAYS",
                        "ENGINE_MAX_DAYS:" + maxRetentionDays + ":" + trigger, purgeable, trigger);
                log.info("log-retention[{}]: ceiling ({}d) purged {} finished run(s)",
                        trigger, maxRetentionDays, purgeable.size());
            }
        }
        purgeOrphanedHistory(cutoff, trigger);
        return deleted;
    }

    private Set<String> resolveLegalHoldRuns(Set<String> legalHoldWorkflowIds) {
        if (legalHoldWorkflowIds == null || legalHoldWorkflowIds.isEmpty()) {
            return Set.of();
        }
        Set<String> held = new HashSet<>();
        for (String wfId : legalHoldWorkflowIds) {
            List<String> runs = retentionRepository.findDistinctWorkflowExecutionIdsByWorkflowId(wfId);
            if (runs != null) {
                held.addAll(runs);
            }
        }
        return held;
    }

    private int deleteRunBatch(List<String> purgeable, boolean includeHistory, String trigger) {
        Set<String> family = expandFamily(purgeable);
        int deleted = 0;
        for (int i = 0; i < purgeable.size(); i += DELETE_BATCH) {
            List<String> batch = purgeable.subList(i, Math.min(i + DELETE_BATCH, purgeable.size()));
            deleted += inNewTx(() -> retentionRepository.deleteByWorkflowExecutionIdIn(batch));
            deleteSubPi(batch, trigger);
            deleteOverrides(batch, trigger);
        }
        deleteSandbox(purgeable, trigger);
        deleteFiles(family, trigger);
        if (includeHistory) {
            deleteHistory(purgeable, trigger);
        }
        return deleted;
    }

    /**
     * {@code null} means the workflow is not eligible for automatic deletion.
     * When {@code maxRetentionDays > 0}, the resolved cutoff is never older than {@code now - maxRetentionDays}.
     */
    Instant resolveCutoff(DeployedDefinitionEntity def) {
        String mode = def.getRetentionMode() == null ? "UNLIMITED" : def.getRetentionMode();
        Instant now = Instant.now();
        Instant policyCutoff = switch (mode) {
            case "UNLIMITED" -> null;
            case "ENGINE_DEFAULT" -> engineDefaultUnlimited
                    ? null
                    : now.minus(Duration.ofDays(Math.max(defaultRetentionDays, 1)));
            case "IMMEDIATE" -> now.plusMillis(1);
            case "HOURS" -> {
                Integer hours = def.getRetentionValue();
                if (hours == null || hours < 1 || hours > 168) {
                    yield null;
                }
                yield now.minus(Duration.ofHours(hours));
            }
            case "DAYS" -> {
                Integer days = def.getRetentionValue();
                if (days == null || days < 1 || days > 3650) {
                    yield null;
                }
                yield now.minus(Duration.ofDays(days));
            }
            default -> null;
        };
        if (maxRetentionDays > 0) {
            Instant ceilingCutoff = now.minus(Duration.ofDays(maxRetentionDays));
            if (policyCutoff == null || policyCutoff.isBefore(ceilingCutoff)) {
                return ceilingCutoff;
            }
        }
        return policyCutoff;
    }

    /**
     * Refuses a run that is still open, still inside the window, or parked on a dispatch or sub-process.
     */
    private boolean unsafe(String runId, Date cutoff) {
        if (sqsEngine == null || !sqsEngine.allInstancesTerminatedBefore(runId, cutoff)) {
            return true;
        }
        if (jdbc == null) {
            return false;
        }
        try {
            if (count("select count(*) from ACT_RU_EXECUTION where BUSINESS_KEY_ = ?", runId) > 0) {
                return true;
            }
            if (count("select count(*) from ACT_HI_PROCINST where BUSINESS_KEY_ = ? and END_TIME_ is null", runId) > 0) {
                return true;
            }
            if (count("select count(*) from dispatch_wait_state where business_key = ? and status = 'PENDING'", runId) > 0) {
                return true;
            }
            Integer pendingSub = jdbc.queryForObject(
                    "select count(*) from sub_pi_pending where status = 'PENDING' and "
                            + "(child_workflow_execution_id = ? or parent_workflow_execution_id = ?)",
                    Integer.class, runId, runId);
            return pendingSub != null && pendingSub > 0;
        } catch (RuntimeException e) {
            log.warn("log-retention: guard query failed; the run stays: {}", e.toString());
            return true;
        }
    }

    private int count(String sql, String runId) {
        Integer n = jdbc.queryForObject(sql, Integer.class, runId);
        return n == null ? 0 : n;
    }

    private Set<String> expandFamily(List<String> runs) {
        Set<String> out = new LinkedHashSet<>(runs);
        if (subProcessCompletionRegistry != null) {
            for (String runId : runs) {
                try {
                    out.addAll(subProcessCompletionRegistry.familyRunIds(runId));
                } catch (RuntimeException ignored) {
                    // A family lookup failure keeps the parent id only.
                }
            }
        }
        if (subPiInvocationRepository != null) {
            for (String runId : runs) {
                try {
                    subPiInvocationRepository.findByParentExecutionIdOrderByIdAsc(runId).forEach(inv -> {
                        if (inv != null && inv.getChildExecutionId() != null && !inv.getChildExecutionId().isBlank()) {
                            out.add(inv.getChildExecutionId());
                        }
                    });
                } catch (RuntimeException ignored) {
                    // The parent run is still purged; a child lookup failure does not widen the delete.
                }
            }
        }
        return out;
    }

    private void deleteSubPi(List<String> batch, String trigger) {
        if (subPiInvocationRepository == null) {
            return;
        }
        try {
            inNewTx(() -> subPiInvocationRepository.deleteByParentOrChildExecutionIdIn(batch));
        } catch (RuntimeException e) {
            log.warn("log-retention[{}]: sub-process index purge failed: {}", trigger, e.toString());
        }
    }

    private void deleteOverrides(List<String> batch, String trigger) {
        if (operatorInputOverrideRepository == null) {
            return;
        }
        try {
            inNewTx(() -> operatorInputOverrideRepository.deleteByWorkflowExecutionIdIn(batch));
        } catch (RuntimeException e) {
            log.warn("log-retention[{}]: operator input purge failed: {}", trigger, e.toString());
        }
    }

    private void deleteSandbox(List<String> runs, String trigger) {
        if (sandboxLogRetentionRepository == null) {
            return;
        }
        try {
            for (int i = 0; i < runs.size(); i += DELETE_BATCH) {
                List<String> batch = runs.subList(i, Math.min(i + DELETE_BATCH, runs.size()));
                inNewTx(() -> sandboxLogRetentionRepository.deleteByWorkflowExecutionIdIn(batch));
            }
        } catch (RuntimeException e) {
            log.warn("log-retention[{}]: sandbox log purge failed: {}", trigger, e.toString());
        }
    }

    private void deleteFiles(Set<String> runIds, String trigger) {
        if (clientFileStore == null || runIds.isEmpty()) {
            return;
        }
        try {
            List<String> all = new ArrayList<>(runIds);
            for (int i = 0; i < all.size(); i += DELETE_BATCH) {
                List<String> batch = all.subList(i, Math.min(i + DELETE_BATCH, all.size()));
                inNewTx(() -> clientFileStore.deleteRunScopes(batch));
            }
        } catch (RuntimeException e) {
            log.warn("log-retention[{}]: stored file purge failed: {}", trigger, e.toString());
        }
    }

    private void deleteHistory(List<String> runs, String trigger) {
        if (activitiHistoryRetentionRepository == null) {
            return;
        }
        try {
            for (int i = 0; i < runs.size(); i += DELETE_BATCH) {
                List<String> batch = runs.subList(i, Math.min(i + DELETE_BATCH, runs.size()));
                List<String> instanceIds = inNewTx(
                        () -> activitiHistoryRetentionRepository.findProcessInstanceIdsByBusinessKeys(batch));
                for (int j = 0; j < instanceIds.size(); j += DELETE_BATCH) {
                    List<String> sub = instanceIds.subList(j, Math.min(j + DELETE_BATCH, instanceIds.size()));
                    inNewTx(() -> activitiHistoryRetentionRepository.deleteByProcessInstanceIds(sub));
                }
            }
        } catch (RuntimeException e) {
            log.warn("log-retention[{}]: engine history purge failed: {}", trigger, e.toString());
        }
    }

    private void purgeOrphanedHistory(Instant cutoff, String trigger) {
        if (activitiHistoryRetentionRepository == null) {
            return;
        }
        try {
            List<String> keys = activitiHistoryRetentionRepository.findOrphanedHistoryBusinessKeys(
                    java.sql.Timestamp.from(cutoff), ORPHAN_HISTORY_LIMIT);
            if (keys == null || keys.isEmpty()) {
                return;
            }
            deleteHistory(keys, trigger + "-orphaned-history");
        } catch (RuntimeException e) {
            log.warn("log-retention[{}]: orphaned engine history purge failed: {}", trigger, e.toString());
        }
    }

    private void writeTombstones(String workflowId, String policyMode, String summary,
                                 List<String> runs, String trigger) {
        if (tombstoneRepository == null) {
            return;
        }
        OffsetDateTime now = OffsetDateTime.now();
        String capped = summary != null && summary.length() <= 256 ? summary
                : (summary == null ? "" : summary.substring(0, 256));
        for (String runId : runs) {
            try {
                inNewTx(() -> {
                    PurgedRunTombstoneEntity row = tombstoneRepository.findById(runId)
                            .orElseGet(PurgedRunTombstoneEntity::new);
                    row.setWorkflowExecutionId(runId);
                    row.setWorkflowId(workflowId);
                    row.setPurgedAt(now);
                    row.setPolicyMode(policyMode);
                    row.setRetentionSummary(capped);
                    tombstoneRepository.save(row);
                    return 1;
                });
            } catch (RuntimeException e) {
                log.warn("log-retention[{}]: tombstone write failed: {}", trigger, e.toString());
            }
        }
    }

    private <T> T inNewTx(Supplier<T> step) {
        if (transactionManager == null) {
            return step.get();
        }
        TransactionTemplate template = new TransactionTemplate(transactionManager);
        template.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        return template.execute(status -> step.get());
    }
}
