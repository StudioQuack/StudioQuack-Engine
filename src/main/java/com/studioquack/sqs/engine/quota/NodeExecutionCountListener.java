package com.studioquack.sqs.engine.quota;

import com.studioquack.sqs.engine.halt.ExecutionHaltGuard;
import com.studioquack.sqs.engine.listener.BpmnNodeLogListener;
import com.studioquack.sqs.status.RunLogModeRegistry;
import lombok.RequiredArgsConstructor;
import org.activiti.engine.delegate.DelegateExecution;
import org.activiti.engine.delegate.event.ActivitiActivityEvent;
import org.activiti.engine.delegate.event.ActivitiEntityEvent;
import org.activiti.engine.delegate.event.ActivitiEvent;
import org.activiti.engine.delegate.event.ActivitiEventListener;
import org.activiti.engine.delegate.event.ActivitiEventType;
import org.activiti.engine.impl.context.Context;
import org.activiti.engine.impl.interceptor.CommandContext;
import org.activiti.engine.impl.persistence.entity.ExecutionEntity;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Counts each {@code ACTIVITY_STARTED} of a designer-visible activity, excluding system integrity
 * probes. Synthetic generator activities are skipped with the same prefix list
 * {@link BpmnNodeLogListener} uses.
 */
@Component
@RequiredArgsConstructor
public class NodeExecutionCountListener implements ActivitiEventListener {

    private final NodeExecutionMeter meter;
    private final ExecutionHaltGuard haltGuard;

    @Autowired(required = false)
    private RunLogModeRegistry runLogModeRegistry;

    @Override
    public void onEvent(ActivitiEvent event) {
        try {
            if (event == null || event.getType() != ActivitiEventType.ACTIVITY_STARTED) {
                return;
            }
            if (!(event instanceof ActivitiActivityEvent activity)) {
                return;
            }
            String activityId = activity.getActivityId();
            if (BpmnNodeLogListener.shouldSkipActivityId(activityId)
                    || BpmnNodeLogListener.isGeneratorInsertedParallel(activityId)) {
                return;
            }
            if (isIntegrityProbe(event)) {
                return;
            }
            meter.recordActivation();
            haltGuard.onNodeActivation();
        } catch (RuntimeException ignored) {
            // A counter must never fail the engine thread.
        }
    }

    private boolean isIntegrityProbe(ActivitiEvent event) {
        if (runLogModeRegistry == null) {
            return false;
        }
        String businessKey = extractBusinessKey(event);
        return businessKey != null && runLogModeRegistry.isIntegrityProbe(businessKey);
    }

    private static String extractBusinessKey(ActivitiEvent event) {
        if (event instanceof ActivitiEntityEvent entityEvent
                && entityEvent.getEntity() instanceof DelegateExecution execution) {
            return execution.getProcessInstanceBusinessKey();
        }
        try {
            CommandContext ctx = Context.getCommandContext();
            if (ctx == null || ctx.getExecutionEntityManager() == null) {
                return null;
            }
            if (ctx.hasInvolvedExecutions()) {
                for (ExecutionEntity involved : ctx.getInvolvedExecutions()) {
                    if (involved == null) {
                        continue;
                    }
                    if (idsEqual(involved.getId(), event.getExecutionId())
                            || idsEqual(involved.getProcessInstanceId(), event.getProcessInstanceId())) {
                        return involved.getProcessInstanceBusinessKey();
                    }
                }
            }
            if (event.getExecutionId() != null) {
                ExecutionEntity byExec = ctx.getExecutionEntityManager().findById(event.getExecutionId());
                if (byExec != null) {
                    return byExec.getProcessInstanceBusinessKey();
                }
            }
            if (event.getProcessInstanceId() != null) {
                ExecutionEntity byPi = ctx.getExecutionEntityManager().findById(event.getProcessInstanceId());
                if (byPi != null) {
                    return byPi.getProcessInstanceBusinessKey();
                }
            }
        } catch (RuntimeException ignored) {
            return null;
        }
        return null;
    }

    private static boolean idsEqual(String left, String right) {
        return left != null && left.equals(right);
    }

    @Override
    public boolean isFailOnException() {
        return false;
    }
}
