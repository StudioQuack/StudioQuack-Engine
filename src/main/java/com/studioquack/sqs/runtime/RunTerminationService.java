package com.studioquack.sqs.runtime;

import com.studioquack.sqs.aimodel.LlmStreamCancellationRegistry;
import com.studioquack.sqs.engine.SqsEngine;
import org.activiti.engine.runtime.ProcessInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.HashSet;
import java.util.Set;

/**
 * Kills one run on this engine: marks it cancelled so late logs and statuses from its in-flight
 * nodes are suppressed, recursively terminates any active child sub-PIs, aborts its LLM streams,
 * reaps its sandbox dispatches, discards pending wait-states, and deletes the process instance.
 */
@Component
public class RunTerminationService {

    private final SqsEngine sqsEngine;
    private final DispatchCancellationRegistry dispatchCancellationRegistry;
    private final CancelledRunGuard cancelledRunGuard;
    private final LlmStreamCancellationRegistry llmStreamCancellationRegistry;
    private final SubProcessCompletionRegistry subProcessCompletionRegistry;
    private final DispatchExecutionRegistry dispatchExecutionRegistry;

    public RunTerminationService(SqsEngine sqsEngine,
                                 DispatchCancellationRegistry dispatchCancellationRegistry,
                                 CancelledRunGuard cancelledRunGuard,
                                 LlmStreamCancellationRegistry llmStreamCancellationRegistry) {
        this(sqsEngine, dispatchCancellationRegistry, cancelledRunGuard,
                llmStreamCancellationRegistry, null, null);
    }

    @Autowired
    public RunTerminationService(SqsEngine sqsEngine,
                                 DispatchCancellationRegistry dispatchCancellationRegistry,
                                 CancelledRunGuard cancelledRunGuard,
                                 LlmStreamCancellationRegistry llmStreamCancellationRegistry,
                                 @Autowired(required = false) SubProcessCompletionRegistry subProcessCompletionRegistry,
                                 @Autowired(required = false) DispatchExecutionRegistry dispatchExecutionRegistry) {
        this.sqsEngine = sqsEngine;
        this.dispatchCancellationRegistry = dispatchCancellationRegistry;
        this.cancelledRunGuard = cancelledRunGuard;
        this.llmStreamCancellationRegistry = llmStreamCancellationRegistry;
        this.subProcessCompletionRegistry = subProcessCompletionRegistry;
        this.dispatchExecutionRegistry = dispatchExecutionRegistry;
    }

    /** What one kill did; {@code terminated} is false when the run was already gone. */
    public record Outcome(String processInstanceId, boolean terminated, int reapedDispatches, int abortedStreams) {
    }

    /**
     * @param runId  the process-instance id, or the workflowExecutionId (business key) the control
     *               plane addresses runs by
     * @param reason recorded as the delete reason in the engine history
     */
    public Outcome terminate(String runId, String reason) {
        return terminateRecursive(runId, reason, new HashSet<>());
    }

    private Outcome terminateRecursive(String runId, String reason, Set<String> visited) {
        if (runId == null || runId.isBlank() || !visited.add(runId)) {
            return new Outcome(runId, false, 0, 0);
        }
        String pid = sqsEngine.resolveProcessInstanceId(runId);
        if (pid != null && !pid.isBlank()) {
            visited.add(pid);
        }

        // Unconditionally mark cancelled BEFORE reaping/deleting — even when the PI already ended —
        // so late logs/statuses from in-flight sandbox workers cannot resurrect or leak after cancel.
        boolean active = sqsEngine.isProcessInstanceActive(pid);
        ProcessInstance instance = active ? sqsEngine.findProcessInstance(pid) : null;
        String businessKey = instance == null ? null : instance.getBusinessKey();
        if (businessKey != null && !businessKey.isBlank()) {
            visited.add(businessKey);
            if (!businessKey.equals(runId)) {
                cancelledRunGuard.markCancelled(businessKey);
            }
        }
        cancelledRunGuard.markCancelled(runId);
        if (pid != null && !pid.isBlank() && !pid.equals(runId) && !pid.equals(businessKey)) {
            cancelledRunGuard.markCancelled(pid);
        }

        int totalReaped = 0;
        int totalAborted = 0;

        // Recursively terminate active child sub-PIs registered under this run.
        if (subProcessCompletionRegistry != null) {
            Set<String> childKeys = new HashSet<>();
            childKeys.addAll(subProcessCompletionRegistry.directChildRunIds(runId));
            if (businessKey != null && !businessKey.isBlank()) {
                childKeys.addAll(subProcessCompletionRegistry.directChildRunIds(businessKey));
            }
            for (String childRunId : childKeys) {
                subProcessCompletionRegistry.cancel(childRunId, reason);
                Outcome childOutcome = terminateRecursive(childRunId, reason, visited);
                totalReaped += childOutcome.reapedDispatches();
                totalAborted += childOutcome.abortedStreams();
            }
        }

        if (!active) {
            totalReaped += dispatchCancellationRegistry.cancelRun(pid);
            totalAborted += abortLlmStreams(pid, runId);
            discardWaitStates(reason, pid, runId, businessKey);
            return new Outcome(pid, false, totalReaped, totalAborted);
        }

        totalAborted += abortLlmStreams(businessKey, runId);
        totalReaped += dispatchCancellationRegistry.cancelRun(pid);
        discardWaitStates(reason, pid, runId, businessKey);
        sqsEngine.deleteProcessInstance(pid, reason);
        return new Outcome(pid, true, totalReaped, totalAborted);
    }

    private void discardWaitStates(String reason, String... keys) {
        if (dispatchExecutionRegistry == null) {
            return;
        }
        Set<String> seen = new HashSet<>();
        for (String k : keys) {
            if (k != null && !k.isBlank() && seen.add(k)) {
                dispatchExecutionRegistry.discardRun(k, reason);
            }
        }
    }

    /** Aborts in-flight LLM streams under every key the run may be addressed by (null-safe). */
    private int abortLlmStreams(String... runKeys) {
        int aborted = 0;
        Set<String> seen = new HashSet<>();
        for (String key : runKeys) {
            if (key != null && !key.isBlank() && seen.add(key)) {
                aborted += llmStreamCancellationRegistry.abortRun(key);
            }
        }
        return aborted;
    }
}
