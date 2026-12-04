package com.studioquack.sqs.retention;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.OffsetDateTime;

/**
 * Compact record that a finished run's local logs were removed under a workflow retention policy.
 */
@Entity
@Table(name = "purged_run_tombstone")
@Getter
@Setter
@NoArgsConstructor
public class PurgedRunTombstoneEntity {

    @Id
    @Column(name = "workflow_execution_id", length = 128, nullable = false)
    private String workflowExecutionId;

    @Column(name = "workflow_id", length = 128)
    private String workflowId;

    @Column(name = "purged_at")
    private OffsetDateTime purgedAt;

    @Column(name = "policy_mode", length = 32)
    private String policyMode;

    @Column(name = "retention_summary", length = 256)
    private String retentionSummary;
}
