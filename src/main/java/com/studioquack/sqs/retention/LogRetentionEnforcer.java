package com.studioquack.sqs.retention;

import com.studioquack.sqs.engine.SqsEngine;
import com.studioquack.sqs.entitlement.EntitlementsHolder;
import com.studioquack.sqs.files.ClientFileStore;
import com.studioquack.sqs.runtime.SubProcessCompletionRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Schedules per-workflow retention sweeps and an opt-in disk-watermark safety valve.
 * Still-running or parked runs are never deleted.
 */
@Slf4j
@Component
public class LogRetentionEnforcer {

    private static final int DELETE_BATCH = 500;

    private final ExecutionHistoryRetentionRepository retentionRepository;
    private final SqsEngine sqsEngine;
    private final DiskSpaceProbe diskProbe;
    private final boolean enabled;
    private final int maxRetentionDays;

    private final boolean diskEnabled;
    private final int diskHighWatermarkPercent;
    private final long diskMinRetentionHours;

    @Autowired(required = false)
    private com.studioquack.sqs.status.log.SandboxLogRetentionRepository sandboxLogRetentionRepository;

    @Autowired(required = false)
    private com.studioquack.sqs.execution.store.SubPiInvocationRepository subPiInvocationRepository;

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
    private WorkflowRetentionPurge workflowRetentionPurge;

    public LogRetentionEnforcer(ExecutionHistoryRetentionRepository retentionRepository,
                                EntitlementsHolder entitlementsHolder,
                                SqsEngine sqsEngine,
                                DiskSpaceProbe diskProbe,
                                boolean enabled,
                                boolean diskEnabled,
                                int diskHighWatermarkPercent,
                                long diskMinRetentionHours) {
        this(retentionRepository, entitlementsHolder, sqsEngine, diskProbe, enabled,
                diskEnabled, diskHighWatermarkPercent, diskMinRetentionHours, 30);
    }

    @Autowired
    public LogRetentionEnforcer(ExecutionHistoryRetentionRepository retentionRepository,
                                EntitlementsHolder entitlementsHolder,
                                SqsEngine sqsEngine,
                                DiskSpaceProbe diskProbe,
                                @Value("${sqs.log-retention.enabled:true}") boolean enabled,
                                @Value("${sqs.log-retention.disk.enabled:false}") boolean diskEnabled,
                                @Value("${sqs.log-retention.disk.high-watermark-percent:90}") int diskHighWatermarkPercent,
                                @Value("${sqs.log-retention.disk.min-retention-hours:24}") long diskMinRetentionHours,
                                @Value("${sqs.log-retention.max-days:30}") int maxRetentionDays) {
        this.retentionRepository = retentionRepository;
        this.sqsEngine = sqsEngine;
        this.diskProbe = diskProbe;
        this.enabled = enabled;
        this.diskEnabled = diskEnabled;
        this.diskHighWatermarkPercent = diskHighWatermarkPercent;
        this.diskMinRetentionHours = diskMinRetentionHours;
        this.maxRetentionDays = maxRetentionDays;
    }

    /**
     * Opt-in disk-watermark sweep, active only on engines with a finite retention ceiling.
     */
    @Scheduled(fixedDelayString = "${sqs.log-retention.disk.interval-ms:300000}",
            initialDelayString = "${sqs.log-retention.disk.interval-ms:300000}")
    public void enforceDiskWatermarkScheduled() {
        if (!enabled || !diskEnabled) {
            return;
        }
        enforceDiskWatermark();
    }

    /**
     * Sheds finished-run history older than the safety floor when disk usage crosses the watermark.
     */
    public int enforceDiskWatermark() {
        // Refuse disk-watermark shedding when disabled or on unlimited-retention engines.
        if (!diskEnabled || maxRetentionDays <= 0) {
            return 0;
        }
        double ratio = diskProbe.usageRatio();
        if (ratio < 0) {
            log.debug("log-retention.disk: usage unknown for {} — skipping watermark sweep", diskProbe.path());
            return 0;
        }
        int usagePct = (int) Math.round(ratio * 100.0);
        if (usagePct < diskHighWatermarkPercent) {
            return 0;
        }
        log.warn("log-retention.disk: usage {}% >= high watermark {}% on {} — shedding finished runs ended > {}h ago",
                usagePct, diskHighWatermarkPercent, diskProbe.path(), diskMinRetentionHours);

        OffsetDateTime floorAt = OffsetDateTime.now().minusHours(diskMinRetentionHours);
        int deleted;
        try {
            deleted = purgeTerminatedBefore(floorAt, "disk-watermark");
        } catch (RuntimeException e) {
            log.warn("log-retention.disk: watermark purge failed: {}", e.toString());
            return 0;
        }

        int afterPct = diskProbe.usagePercent();
        if (afterPct >= diskHighWatermarkPercent) {
            log.error("log-retention.disk: usage still {}% after shedding {} row(s) — remaining history is "
                            + "live or within the {}h safety floor. Free disk manually or lower "
                            + "min-retention-hours. ALERT", afterPct, deleted, diskMinRetentionHours);
        } else {
            log.info("log-retention.disk: shed {} row(s); usage now {}% (< high watermark {}%)",
                    deleted, afterPct, diskHighWatermarkPercent);
        }
        return deleted;
    }

    /**
     * Applies each deployed workflow's retention window and the engine's ceiling sweep.
     */
    @Scheduled(fixedDelayString = "${sqs.log-retention.policy.interval-ms:300000}",
            initialDelayString = "${sqs.log-retention.policy.interval-ms:300000}")
    public void enforceWorkflowPoliciesScheduled() {
        if (!enabled || workflowRetentionPurge == null) {
            return;
        }
        workflowRetentionPurge.sweep();
    }

    /**
     * Runs the per-workflow retention sweep immediately and returns the number of rows removed.
     */
    public int enforceWorkflowPolicies() {
        if (workflowRetentionPurge == null) {
            return 0;
        }
        return workflowRetentionPurge.sweep();
    }

    /**
     * Deletes finished runs of {@code workflowId} that are older than that workflow's policy.
     */
    public int purgeForWorkflow(String workflowId, String trigger) {
        if (workflowRetentionPurge == null) {
            return 0;
        }
        return workflowRetentionPurge.purge(workflowId, trigger);
    }

    /**
     * Starts {@link #purgeForWorkflow} on a virtual thread so a deploy acknowledgement does not wait.
     */
    public void purgeForWorkflowAsync(String workflowId, String trigger) {
        Thread.ofVirtual().name("retention-" + trigger).start(() -> {
            try {
                purgeForWorkflow(workflowId, trigger);
            } catch (RuntimeException e) {
                log.warn("log-retention[{}]: async purge failed workflow={}: {}", trigger, workflowId, e.toString());
            }
        });
    }

    private int purgeTerminatedBefore(OffsetDateTime cutoffAt, String reason) {
        Date cutoff = Date.from(cutoffAt.toInstant());
        List<String> candidateRuns = inRequiresNew(
                () -> retentionRepository.findDistinctWorkflowExecutionIdsCreatedBefore(cutoffAt));
        if (candidateRuns.isEmpty()) {
            return 0;
        }
        List<String> purgeableRuns = new ArrayList<>();
        for (String runId : candidateRuns) {
            if (sqsEngine.allInstancesTerminatedBefore(runId, cutoff)) {
                purgeableRuns.add(runId);
            }
        }
        if (purgeableRuns.isEmpty()) {
            log.debug("log-retention[{}]: {} candidate run(s) before cutoff; none terminated+aged — nothing purged",
                    reason, candidateRuns.size());
            return 0;
        }
        Set<String> familyRunIds = expandFamilyRunIds(purgeableRuns);
        int deleted = 0;
        for (int i = 0; i < purgeableRuns.size(); i += DELETE_BATCH) {
            List<String> batch = purgeableRuns.subList(i, Math.min(i + DELETE_BATCH, purgeableRuns.size()));
            deleted += inRequiresNew(() -> retentionRepository.deleteByWorkflowExecutionIdIn(batch));
            purgeSubPiInvocations(batch, reason);
            purgeOperatorInputOverrides(batch, reason);
        }
        int sandboxDeleted = purgeSandboxLogs(purgeableRuns, reason);
        int filesDeleted = purgeClientFiles(familyRunIds, reason);
        int historyDeleted = purgeActivitiHistory(purgeableRuns, reason);
        log.info("log-retention[{}]: purged {} execution_context row(s) + {} sandbox_log row(s) "
                        + "+ {} client_file row(s) + {} ACT_HI_PROCINST row(s) across {} terminated run(s)",
                reason, deleted, sandboxDeleted, filesDeleted, historyDeleted, purgeableRuns.size());
        return deleted;
    }

    private int purgeActivitiHistory(List<String> purgeableRuns, String reason) {
        if (activitiHistoryRetentionRepository == null || purgeableRuns.isEmpty()) {
            return 0;
        }
        try {
            int deleted = 0;
            for (int i = 0; i < purgeableRuns.size(); i += DELETE_BATCH) {
                List<String> batch = purgeableRuns.subList(i, Math.min(i + DELETE_BATCH, purgeableRuns.size()));
                List<String> instanceIds = inRequiresNew(
                        () -> activitiHistoryRetentionRepository.findProcessInstanceIdsByBusinessKeys(batch));
                for (int j = 0; j < instanceIds.size(); j += DELETE_BATCH) {
                    List<String> subBatch = instanceIds.subList(j, Math.min(j + DELETE_BATCH, instanceIds.size()));
                    deleted += inRequiresNew(
                            () -> activitiHistoryRetentionRepository.deleteByProcessInstanceIds(subBatch));
                }
            }
            return deleted;
        } catch (RuntimeException e) {
            log.warn("log-retention[{}]: ACT_HI_* purge failed: {}", reason, e.toString());
            return 0;
        }
    }

    private <T> T inRequiresNew(Supplier<T> step) {
        if (transactionManager == null) {
            return step.get();
        }
        TransactionTemplate tpl = new TransactionTemplate(transactionManager);
        tpl.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        return tpl.execute(status -> step.get());
    }

    private Set<String> expandFamilyRunIds(List<String> purgeableRuns) {
        Set<String> out = new LinkedHashSet<>(purgeableRuns);
        if (subProcessCompletionRegistry != null) {
            for (String r : purgeableRuns) {
                try {
                    out.addAll(subProcessCompletionRegistry.familyRunIds(r));
                } catch (RuntimeException ignored) {
                }
            }
        }
        if (subPiInvocationRepository != null) {
            for (String r : purgeableRuns) {
                try {
                    subPiInvocationRepository.findByParentExecutionIdOrderByIdAsc(r)
                            .forEach(inv -> {
                                if (inv != null && inv.getChildExecutionId() != null
                                        && !inv.getChildExecutionId().isBlank()) {
                                    out.add(inv.getChildExecutionId());
                                }
                            });
                } catch (RuntimeException ignored) {
                }
            }
        }
        return out;
    }

    private int purgeClientFiles(Set<String> runIds, String reason) {
        if (clientFileStore == null || runIds == null || runIds.isEmpty()) {
            return 0;
        }
        try {
            List<String> allIds = new ArrayList<>(runIds);
            int deleted = 0;
            for (int i = 0; i < allIds.size(); i += DELETE_BATCH) {
                List<String> batch = allIds.subList(i, Math.min(i + DELETE_BATCH, allIds.size()));
                deleted += inRequiresNew(() -> clientFileStore.deleteRunScopes(batch));
            }
            return deleted;
        } catch (RuntimeException e) {
            log.warn("log-retention[{}]: client_file purge failed: {}", reason, e.toString());
            return 0;
        }
    }

    private int purgeSandboxLogs(List<String> purgeableRuns, String reason) {
        if (sandboxLogRetentionRepository == null || purgeableRuns.isEmpty()) {
            return 0;
        }
        try {
            int deleted = 0;
            for (int i = 0; i < purgeableRuns.size(); i += DELETE_BATCH) {
                List<String> batch = purgeableRuns.subList(i, Math.min(i + DELETE_BATCH, purgeableRuns.size()));
                deleted += inRequiresNew(() -> sandboxLogRetentionRepository.deleteByWorkflowExecutionIdIn(batch));
            }
            return deleted;
        } catch (RuntimeException e) {
            log.warn("log-retention[{}]: sandbox_log purge failed: {}", reason, e.toString());
            return 0;
        }
    }

    private void purgeSubPiInvocations(List<String> batch, String reason) {
        if (subPiInvocationRepository == null || batch == null || batch.isEmpty()) {
            return;
        }
        try {
            int deleted = inRequiresNew(() -> subPiInvocationRepository.deleteByParentOrChildExecutionIdIn(batch));
            log.debug("log-retention[{}]: purged {} sub_pi_invocation row(s) for {} run(s)",
                    reason, deleted, batch.size());
        } catch (RuntimeException e) {
            log.warn("log-retention[{}]: sub_pi_invocation purge failed (runs={}): {}",
                    reason, batch.size(), e.toString());
        }
    }

    private void purgeOperatorInputOverrides(List<String> batch, String reason) {
        if (operatorInputOverrideRepository == null || batch == null || batch.isEmpty()) {
            return;
        }
        try {
            long deleted = inRequiresNew(() -> operatorInputOverrideRepository.deleteByWorkflowExecutionIdIn(batch));
            log.debug("log-retention[{}]: purged {} operator_input_override row(s) for {} run(s)",
                    reason, deleted, batch.size());
        } catch (RuntimeException e) {
            log.warn("log-retention[{}]: operator_input_override purge failed (runs={}): {}",
                    reason, batch.size(), e.toString());
        }
    }
}
