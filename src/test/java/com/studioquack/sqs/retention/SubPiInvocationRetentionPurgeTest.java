package com.studioquack.sqs.retention;

import com.studioquack.sqs.engine.SqsEngine;
import com.studioquack.sqs.execution.store.SubPiInvocationRepository;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.OffsetDateTime;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SubPiInvocationRetentionPurgeTest {

    private final ExecutionHistoryRetentionRepository contextRepo = mock(ExecutionHistoryRetentionRepository.class);
    private final SubPiInvocationRepository indexRepo = mock(SubPiInvocationRepository.class);
    private final SqsEngine engine = mock(SqsEngine.class);

    private WorkflowRetentionPurge purge(int maxDays) {
        WorkflowRetentionPurge p = new WorkflowRetentionPurge(contextRepo, engine, 30, maxDays <= 0, maxDays);
        ReflectionTestUtils.setField(p, "subPiInvocationRepository", indexRepo);
        return p;
    }

    private H2LogRetentionService h2Service() {
        H2LogRetentionService service = new H2LogRetentionService(contextRepo, engine);
        ReflectionTestUtils.setField(service, "subPiInvocationRepository", indexRepo);
        return service;
    }

    @Test
    void terminatedAndAgedRunLosesSubPiIndexToo() {
        when(contextRepo.findDistinctWorkflowExecutionIdsCreatedBefore(any(OffsetDateTime.class)))
                .thenReturn(List.of("run-old"));
        when(engine.allInstancesTerminatedBefore(eq("run-old"), any(Date.class))).thenReturn(true);
        when(contextRepo.deleteByWorkflowExecutionIdIn(anyCollection())).thenReturn(3);

        purge(30).sweepUnregisteredRuns(Set.of(), "SCHEDULED");

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Collection<String>> batch = ArgumentCaptor.forClass(Collection.class);
        verify(indexRepo).deleteByParentOrChildExecutionIdIn(batch.capture());
        assertTrue(batch.getValue().contains("run-old"));
    }

    @Test
    void liveRunKeepsSubPiIndex() {
        when(contextRepo.findDistinctWorkflowExecutionIdsCreatedBefore(any(OffsetDateTime.class)))
                .thenReturn(List.of("run-live"));
        when(engine.allInstancesTerminatedBefore(eq("run-live"), any(Date.class))).thenReturn(false);

        purge(30).sweepUnregisteredRuns(Set.of(), "SCHEDULED");

        verify(contextRepo, never()).deleteByWorkflowExecutionIdIn(anyCollection());
        verify(indexRepo, never()).deleteByParentOrChildExecutionIdIn(anyCollection());
    }

    @Test
    void unlimitedCeilingSkipsContextAndIndex() {
        purge(-1).sweepUnregisteredRuns(Set.of(), "SCHEDULED");

        verify(contextRepo, never()).deleteByWorkflowExecutionIdIn(anyCollection());
        verify(indexRepo, never()).deleteByParentOrChildExecutionIdIn(anyCollection());
    }

    @Test
    void logDeleteOlderThanPurgesIndexOfTerminatedRunNotLive() {
        when(contextRepo.findDistinctWorkflowExecutionIdsCreatedBefore(any(OffsetDateTime.class)))
                .thenReturn(List.of("run-old"));
        when(engine.allInstancesTerminatedBefore(eq("run-old"), any(Date.class))).thenReturn(true);
        when(contextRepo.deleteByWorkflowExecutionIdIn(anyCollection())).thenReturn(2);

        h2Service().deleteBefore(java.time.Instant.now().minusSeconds(86_400));

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Collection<String>> batch = ArgumentCaptor.forClass(Collection.class);
        verify(indexRepo).deleteByParentOrChildExecutionIdIn(batch.capture());
        assertTrue(batch.getValue().contains("run-old"));

        when(contextRepo.findDistinctWorkflowExecutionIdsCreatedBefore(any(OffsetDateTime.class)))
                .thenReturn(List.of("run-live"));
        when(engine.allInstancesTerminatedBefore(eq("run-live"), any(Date.class))).thenReturn(false);

        h2Service().deleteBefore(java.time.Instant.now().minusSeconds(86_400));

        verify(indexRepo).deleteByParentOrChildExecutionIdIn(anyCollection());
    }

    @Test
    void indexDeleteFailureDoesNotBlockContextDelete() {
        when(contextRepo.findDistinctWorkflowExecutionIdsCreatedBefore(any(OffsetDateTime.class)))
                .thenReturn(List.of("run-old"));
        when(engine.allInstancesTerminatedBefore(eq("run-old"), any(Date.class))).thenReturn(true);
        when(contextRepo.deleteByWorkflowExecutionIdIn(anyCollection())).thenReturn(3);
        when(indexRepo.deleteByParentOrChildExecutionIdIn(anyCollection()))
                .thenThrow(new RuntimeException("index unavailable"));

        assertEquals(3, purge(30).sweepUnregisteredRuns(Set.of(), "SCHEDULED"));
        verify(contextRepo).deleteByWorkflowExecutionIdIn(anyCollection());

        ExecutionHistoryPurgeService.PurgeResult result =
                h2Service().deleteBefore(java.time.Instant.now().minusSeconds(86_400));
        assertEquals(3, result.rowsDeleted());
        assertEquals(1, result.runsAffected());
    }
}
