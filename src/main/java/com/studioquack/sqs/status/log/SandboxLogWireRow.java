package com.studioquack.sqs.status.log;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * Per-node sandbox-log row returned by on-demand run reads ({@code run-details}, {@code run-node-io},
 * {@code run-logs}).
 *
 * @param cdate ISO-8601 daemon-local creation time of the row
 * @param logId per-attempt identity: the local {@code sandbox_log} row id
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record SandboxLogWireRow(
        String nodeId,
        String nodeName,
        String status,
        Integer exitCode,
        Long durationMs,
        String language,
        String containerId,
        String stdout,
        String stderr,
        String errorMessage,
        Object input,
        Object output,
        Object appliedInputs,
        java.util.List<String> unknownInputParameters,
        String failureKind,
        String postureNote,
        String cdate,
        String logId,
        Boolean retry,
        Object editedInput,
        Object editedOutput) {

    /** Pre-identity shape: no per-attempt id ({@code logId} stays null). */
    public SandboxLogWireRow(String nodeId, String nodeName, String status, Integer exitCode,
                             Long durationMs, String language, String containerId, String stdout,
                             String stderr, String errorMessage, Object input, Object output,
                             Object appliedInputs, java.util.List<String> unknownInputParameters,
                             String failureKind, String postureNote, String cdate) {
        this(nodeId, nodeName, status, exitCode, durationMs, language, containerId, stdout, stderr,
                errorMessage, input, output, appliedInputs, unknownInputParameters, failureKind,
                postureNote, cdate, null, null, null, null);
    }

    /** Pre-retry shape: {@code retry} stays null. */
    public SandboxLogWireRow(String nodeId, String nodeName, String status, Integer exitCode,
                             Long durationMs, String language, String containerId, String stdout,
                             String stderr, String errorMessage, Object input, Object output,
                             Object appliedInputs, java.util.List<String> unknownInputParameters,
                             String failureKind, String postureNote, String cdate, String logId) {
        this(nodeId, nodeName, status, exitCode, durationMs, language, containerId, stdout, stderr,
                errorMessage, input, output, appliedInputs, unknownInputParameters, failureKind,
                postureNote, cdate, logId, null, null, null);
    }

    /** Pre-override shape: {@code editedInput} and {@code editedOutput} stay null. */
    public SandboxLogWireRow(String nodeId, String nodeName, String status, Integer exitCode,
                             Long durationMs, String language, String containerId, String stdout,
                             String stderr, String errorMessage, Object input, Object output,
                             Object appliedInputs, java.util.List<String> unknownInputParameters,
                             String failureKind, String postureNote, String cdate, String logId,
                             Boolean retry) {
        this(nodeId, nodeName, status, exitCode, durationMs, language, containerId, stdout, stderr,
                errorMessage, input, output, appliedInputs, unknownInputParameters, failureKind,
                postureNote, cdate, logId, retry, null, null);
    }

    public SandboxLogWireRow withEditedIo(Object editedInput, Object editedOutput) {
        return new SandboxLogWireRow(nodeId, nodeName, status, exitCode, durationMs, language,
                containerId, stdout, stderr, errorMessage, input, output, appliedInputs,
                unknownInputParameters, failureKind, postureNote, cdate, logId, retry,
                editedInput, editedOutput);
    }
}
