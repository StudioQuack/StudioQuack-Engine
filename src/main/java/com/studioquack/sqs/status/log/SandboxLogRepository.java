package com.studioquack.sqs.status.log;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.data.repository.query.Param;

import java.time.OffsetDateTime;
import java.util.Collection;
import java.util.List;

/**
 * Data access for the local {@code sandbox_log} store. Queries are JPQL so the database dialect
 * stays outside this interface.
 */
public interface SandboxLogRepository extends Repository<SandboxLogEntity, String> {

    /** Append one node record. Insert-only in practice — retention deletes by run, never updates. */
    SandboxLogEntity save(SandboxLogEntity entity);

    /** Test/diagnostic hook: rows held locally for one run. */
    long countByWorkflowExecutionId(String workflowExecutionId);

    /** Test/diagnostic hook: every local row for one run, oldest first. */
    List<SandboxLogEntity> findByWorkflowExecutionIdOrderByCdateAsc(String workflowExecutionId);

    /** Every local row across a run and its function-port sub-processes, oldest first. */
    @Query("select e from SandboxLogEntity e where e.workflowExecutionId in :runIds order by e.cdate asc, e.id asc")
    List<SandboxLogEntity> findByWorkflowExecutionIdInOrderByCdateAsc(@Param("runIds") Collection<String> workflowExecutionIds);

    /** Paged batch-flush scan ordered deterministically by {@code (cdate, id)}. */
    @Query("select e from SandboxLogEntity e where e.workflowExecutionId = :runId order by e.cdate asc, e.id asc")
    List<SandboxLogEntity> findPageByWorkflowExecutionId(@Param("runId") String workflowExecutionId,
                                                         org.springframework.data.domain.Pageable pageable);

    /** Bounded reverse-channel pull: rows strictly after {@code since}, oldest first. */
    @Query("select e from SandboxLogEntity e where e.cdate > :since order by e.cdate asc")
    List<SandboxLogEntity> findAfter(@Param("since") OffsetDateTime since,
                                     org.springframework.data.domain.Pageable pageable);

    /** Bounded reverse-channel pull when no cursor is supplied: newest rows first. */
    @Query("select e from SandboxLogEntity e order by e.cdate desc")
    List<SandboxLogEntity> findRecent(org.springframework.data.domain.Pageable pageable);

    /** Lightweight metadata projection excluding multi-MB I/O and stream CLOBs. */
    record EngineLogSummaryRow(
            String id,
            String workflowExecutionId,
            String nodeId,
            String nodeName,
            String status,
            String language,
            Long durationMs,
            Integer exitCode,
            String failureKind,
            String errorMessage,
            OffsetDateTime cdate,
            Boolean retry) {
    }

    @Query("select new com.studioquack.sqs.status.log.SandboxLogRepository$EngineLogSummaryRow("
            + "e.id, e.workflowExecutionId, e.nodeId, e.nodeName, e.status, e.language, "
            + "e.durationMs, e.exitCode, e.failureKind, e.errorMessage, e.cdate, e.retry) "
            + "from SandboxLogEntity e where e.workflowExecutionId = :runId order by e.cdate asc, e.id asc")
    List<EngineLogSummaryRow> findSummaryByRun(@Param("runId") String runId,
                                               org.springframework.data.domain.Pageable pageable);

    @Query("select new com.studioquack.sqs.status.log.SandboxLogRepository$EngineLogSummaryRow("
            + "e.id, e.workflowExecutionId, e.nodeId, e.nodeName, e.status, e.language, "
            + "e.durationMs, e.exitCode, e.failureKind, e.errorMessage, e.cdate, e.retry) "
            + "from SandboxLogEntity e where e.workflowExecutionId in :runIds order by e.cdate asc, e.id asc")
    List<EngineLogSummaryRow> findSummaryByRunIn(@Param("runIds") Collection<String> runIds,
                                                 org.springframework.data.domain.Pageable pageable);

    @Query("select new com.studioquack.sqs.status.log.SandboxLogRepository$EngineLogSummaryRow("
            + "e.id, e.workflowExecutionId, e.nodeId, e.nodeName, e.status, e.language, "
            + "e.durationMs, e.exitCode, e.failureKind, e.errorMessage, e.cdate, e.retry) "
            + "from SandboxLogEntity e where e.workflowExecutionId = :runId and e.cdate > :since "
            + "order by e.cdate asc, e.id asc")
    List<EngineLogSummaryRow> findSummaryByRunAndAfter(@Param("runId") String runId,
                                                       @Param("since") OffsetDateTime since,
                                                       org.springframework.data.domain.Pageable pageable);

    @Query("select new com.studioquack.sqs.status.log.SandboxLogRepository$EngineLogSummaryRow("
            + "e.id, e.workflowExecutionId, e.nodeId, e.nodeName, e.status, e.language, "
            + "e.durationMs, e.exitCode, e.failureKind, e.errorMessage, e.cdate, e.retry) "
            + "from SandboxLogEntity e where e.workflowExecutionId in :runIds and e.cdate > :since "
            + "order by e.cdate asc, e.id asc")
    List<EngineLogSummaryRow> findSummaryByRunInAndAfter(@Param("runIds") Collection<String> runIds,
                                                         @Param("since") OffsetDateTime since,
                                                         org.springframework.data.domain.Pageable pageable);

    @Query("select new com.studioquack.sqs.status.log.SandboxLogRepository$EngineLogSummaryRow("
            + "e.id, e.workflowExecutionId, e.nodeId, e.nodeName, e.status, e.language, "
            + "e.durationMs, e.exitCode, e.failureKind, e.errorMessage, e.cdate, e.retry) "
            + "from SandboxLogEntity e where e.cdate > :since order by e.cdate asc, e.id asc")
    List<EngineLogSummaryRow> findSummaryAfter(@Param("since") OffsetDateTime since,
                                               org.springframework.data.domain.Pageable pageable);

    @Query("select new com.studioquack.sqs.status.log.SandboxLogRepository$EngineLogSummaryRow("
            + "e.id, e.workflowExecutionId, e.nodeId, e.nodeName, e.status, e.language, "
            + "e.durationMs, e.exitCode, e.failureKind, e.errorMessage, e.cdate, e.retry) "
            + "from SandboxLogEntity e order by e.cdate desc, e.id desc")
    List<EngineLogSummaryRow> findSummaryRecent(org.springframework.data.domain.Pageable pageable);
}
