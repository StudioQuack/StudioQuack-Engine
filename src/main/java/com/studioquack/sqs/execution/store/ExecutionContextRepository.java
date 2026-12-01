package com.studioquack.sqs.execution.store;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

/**
 * Repository for the encrypted {@code execution_context} table.
 * Lookups cover the live ref, retry history, the run seed, and the latest attempt at a node.
 */
@Repository
public interface ExecutionContextRepository extends JpaRepository<ExecutionContextEntity, String> {

    Optional<ExecutionContextEntity> findByNodeRefId(String nodeRefId);

    List<ExecutionContextEntity> findByExecutionIdOrderByRevisionAsc(String executionId);

    List<ExecutionContextEntity> findByExecutionIdOrderByRevisionAscCdateAscNodeRefIdAsc(String executionId);

    /** Replay seed lookup: the earliest attempt of the whole run (cdate, revision, nodeRefId). */
    Optional<ExecutionContextEntity> findFirstByExecutionIdOrderByCdateAscRevisionAsc(String executionId);

    Optional<ExecutionContextEntity> findFirstByExecutionIdOrderByCdateAscRevisionAscNodeRefIdAsc(String executionId);

    Optional<ExecutionContextEntity> findFirstByExecutionIdAndBpmnFlowNodeIdOrderByRevisionDesc(
            String executionId, String bpmnFlowNodeId);

    long countByExecutionIdAndBpmnFlowNodeId(String executionId, String bpmnFlowNodeId);

    @Query("select coalesce(max(e.revision), -1) from ExecutionContextEntity e "
            + "where e.executionId = :executionId and e.bpmnFlowNodeId = :bpmnFlowNodeId")
    long findMaxRevision(@Param("executionId") String executionId,
                         @Param("bpmnFlowNodeId") String bpmnFlowNodeId);

    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("delete from ExecutionContextEntity e where e.executionId = :executionId and e.nodeRefId <> :seedNodeRefId")
    int deleteByExecutionIdAndNodeRefIdNot(@Param("executionId") String executionId,
                                           @Param("seedNodeRefId") String seedNodeRefId);

    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("delete from ExecutionContextEntity e where e.executionId = :executionId")
    int deleteByExecutionId(@Param("executionId") String executionId);

    @Query("select distinct e.workflowId from ExecutionContextEntity e "
            + "where e.executionId in :executionIds and e.workflowId is not null")
    List<String> findDistinctWorkflowIdsByExecutionIdIn(@Param("executionIds") Collection<String> executionIds);
}
