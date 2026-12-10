package com.studioquack.sqs.command;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.studioquack.sqs.execution.context.ExecutionContext;
import com.studioquack.sqs.status.RunLogMode;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;

/**
 * Wire payload of a control-plane {@code start-run} command.
 *
 * @param workflowExecutionId stable run id — the engine businessKey (required)
 * @param processKey BPMN process key to start the latest version of (used when no pinned id)
 * @param processDefinitionId exact deployed definition id to pin (Designer Run); optional
 * @param seedVars REF-ONLY start variables (optional)
 * @param seedContext optional node context to seal into the store, yielding the seed ref
 * @param logMode per-run log policy string (optional; defaults to {@link RunLogMode#METADATA_ONLY})
 * @param runOrigin server-stamped origin. {@code DESIGNER_TEST} selects a live stream.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record StartRunCommandPayload(
        String workflowExecutionId,
        String processKey,
        String processDefinitionId,
        Map<String, Object> seedVars,
        ExecutionContext seedContext,
        String logMode,
        String runOrigin) {

    /** Back-compat convenience: no explicit log mode or origin. */
    public StartRunCommandPayload(String workflowExecutionId, String processKey, String processDefinitionId,
                                  Map<String, Object> seedVars, ExecutionContext seedContext) {
        this(workflowExecutionId, processKey, processDefinitionId, seedVars, seedContext, (String) null, null);
    }

    /** Payload that names a log mode and no origin. */
    public StartRunCommandPayload(String workflowExecutionId, String processKey, String processDefinitionId,
                                  Map<String, Object> seedVars, ExecutionContext seedContext, RunLogMode logMode) {
        this(workflowExecutionId, processKey, processDefinitionId, seedVars, seedContext,
                logMode == null ? null : logMode.name(), null);
    }

    public boolean hasPinnedDefinition() {
        return StringUtils.isNotBlank(processDefinitionId);
    }

    public boolean hasProcessKey() {
        return StringUtils.isNotBlank(processKey);
    }

    public boolean isStartable() {
        return StringUtils.isNotBlank(workflowExecutionId) && (hasPinnedDefinition() || hasProcessKey());
    }

    public boolean isIntegrityProbe() {
        return runOrigin != null && "INTEGRITY_PROBE".equalsIgnoreCase(runOrigin.trim());
    }

    // Only DESIGNER_TEST (or an explicit STREAM / DESIGNER_STREAM when runOrigin is absent) streams payloads.
    public RunLogMode resolvedMode() {
        if (runOrigin != null && !runOrigin.isBlank()) {
            return "DESIGNER_TEST".equalsIgnoreCase(runOrigin.trim())
                    ? RunLogMode.DESIGNER_STREAM
                    : RunLogMode.METADATA_ONLY;
        }
        if (logMode != null && ("STREAM".equalsIgnoreCase(logMode.trim())
                || "DESIGNER_STREAM".equalsIgnoreCase(logMode.trim()))) {
            return RunLogMode.DESIGNER_STREAM;
        }
        return RunLogMode.METADATA_ONLY;
    }
}
