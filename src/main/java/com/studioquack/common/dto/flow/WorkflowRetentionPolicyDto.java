package com.studioquack.common.dto.flow;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Getter;
import lombok.Setter;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * How long one workflow's finished-run logs stay on the engine.
 * A missing value deserializes as {@link Mode#UNLIMITED}.
 */
@Getter
@Setter
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonInclude(JsonInclude.Include.NON_NULL)
public class WorkflowRetentionPolicyDto {

    public enum Mode {
        ENGINE_DEFAULT,
        IMMEDIATE,
        HOURS,
        DAYS,
        UNLIMITED
    }

    private Mode mode = Mode.UNLIMITED;
    private Integer retentionDays;
    private Integer retentionHours;
    private Boolean purgeOnDeploy;
    private Boolean includeActivitiHistory;

    public static WorkflowRetentionPolicyDto unlimitedDefault() {
        WorkflowRetentionPolicyDto dto = new WorkflowRetentionPolicyDto();
        dto.setMode(Mode.UNLIMITED);
        dto.validate();
        return dto;
    }

    public static WorkflowRetentionPolicyDto engineDefault() {
        WorkflowRetentionPolicyDto dto = new WorkflowRetentionPolicyDto();
        dto.setMode(Mode.ENGINE_DEFAULT);
        dto.validate();
        return dto;
    }

    /**
     * Rejects an hours or days value outside its bounds.
     * Fills omitted booleans: purge after deploy except for {@link Mode#UNLIMITED}, and keep engine history.
     */
    public void validate() {
        if (mode == null) {
            mode = Mode.UNLIMITED;
        }
        if (mode == Mode.HOURS && (retentionHours == null || retentionHours < 1 || retentionHours > 168)) {
            throw new IllegalArgumentException("retentionHours must be between 1 and 168");
        }
        if (mode == Mode.DAYS && (retentionDays == null || retentionDays < 1 || retentionDays > 3650)) {
            throw new IllegalArgumentException("retentionDays must be between 1 and 3650");
        }
        if (purgeOnDeploy == null) {
            purgeOnDeploy = mode != Mode.UNLIMITED;
        }
        if (includeActivitiHistory == null) {
            includeActivitiHistory = Boolean.TRUE;
        }
    }

    public boolean purgeOnDeployEnabled() {
        if (purgeOnDeploy != null) {
            return purgeOnDeploy;
        }
        return mode != Mode.UNLIMITED;
    }

    public boolean includeActivitiHistoryEnabled() {
        return includeActivitiHistory == null || includeActivitiHistory;
    }

    /** Stable text folded into {@link #policyHash()} so a retention-only edit changes the deploy hash. */
    public String canonical() {
        Mode effective = mode == null ? Mode.UNLIMITED : mode;
        return effective.name()
                + "|d=" + retentionDays
                + "|h=" + retentionHours
                + "|purge=" + purgeOnDeployEnabled()
                + "|history=" + includeActivitiHistoryEnabled();
    }

    public static String canonicalOf(WorkflowRetentionPolicyDto policy) {
        if (policy == null) {
            return unlimitedDefault().canonical();
        }
        return policy.canonical();
    }

    public String policyHash() {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(canonical().getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
