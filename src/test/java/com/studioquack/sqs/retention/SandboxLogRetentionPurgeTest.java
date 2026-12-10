package com.studioquack.sqs.retention;

import com.studioquack.sqs.engine.SqsEngine;
import com.studioquack.sqs.status.log.SandboxLogRetentionRepository;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.OffsetDateTime;
import java.util.Date;
import java.util.List;
import java.util.Set;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SandboxLogRetentionPurgeTest {

    private final ExecutionHistoryRetentionRepository contextRepo = mock(ExecutionHistoryRetentionRepository.class);
    private final SandboxLogRetentionRepository sandboxRepo = mock(SandboxLogRetentionRepository.class);
    private final SqsEngine engine = mock(SqsEngine.class);

    private WorkflowRetentionPurge purge(int maxDays) {
        WorkflowRetentionPurge p = new WorkflowRetentionPurge(contextRepo, engine, 30, maxDays <= 0, maxDays);
        ReflectionTestUtils.setField(p, "sandboxLogRetentionRepository", sandboxRepo);
        return p;
    }

    @Test
    void terminatedAndAgedRunLosesSandboxLogsToo() {
        when(contextRepo.findDistinctWorkflowExecutionIdsCreatedBefore(any(OffsetDateTime.class)))
                .thenReturn(List.of("run-old"));
        when(sandboxRepo.findDistinctWorkflowExecutionIdsCreatedBefore(any(OffsetDateTime.class)))
                .thenReturn(List.of("run-old"));
        when(engine.allInstancesTerminatedBefore(eq("run-old"), any(Date.class))).thenReturn(true);
        when(contextRepo.deleteByWorkflowExecutionIdIn(anyCollection())).thenReturn(3);
        when(sandboxRepo.deleteByWorkflowExecutionIdIn(anyCollection())).thenReturn(5);

        purge(30).sweepUnregisteredRuns(Set.of(), "SCHEDULED");

        verify(sandboxRepo).deleteByWorkflowExecutionIdIn(anyCollection());
    }

    @Test
    void liveRunKeepsSandboxLogs() {
        when(contextRepo.findDistinctWorkflowExecutionIdsCreatedBefore(any(OffsetDateTime.class)))
                .thenReturn(List.of("run-live"));
        when(engine.allInstancesTerminatedBefore(eq("run-live"), any(Date.class))).thenReturn(false);

        purge(30).sweepUnregisteredRuns(Set.of(), "SCHEDULED");

        verify(contextRepo, never()).deleteByWorkflowExecutionIdIn(anyCollection());
        verify(sandboxRepo, never()).deleteByWorkflowExecutionIdIn(anyCollection());
    }

    @Test
    void unlimitedCeilingSkipsUnregisteredSweep() {
        purge(-1).sweepUnregisteredRuns(Set.of(), "SCHEDULED");

        verify(contextRepo, never()).deleteByWorkflowExecutionIdIn(anyCollection());
        verify(sandboxRepo, never()).deleteByWorkflowExecutionIdIn(anyCollection());
    }

    @Test
    void logDeleteOlderThanPurgesSandboxLogsOfTheSameRuns() {
        H2LogRetentionService service = new H2LogRetentionService(contextRepo, engine);
        ReflectionTestUtils.setField(service, "sandboxLogRetentionRepository", sandboxRepo);
        when(contextRepo.findDistinctWorkflowExecutionIdsCreatedBefore(any(OffsetDateTime.class)))
                .thenReturn(List.of("run-old"));
        when(engine.allInstancesTerminatedBefore(eq("run-old"), any(Date.class))).thenReturn(true);
        when(contextRepo.deleteByWorkflowExecutionIdIn(anyCollection())).thenReturn(2);
        when(sandboxRepo.deleteByWorkflowExecutionIdIn(anyCollection())).thenReturn(4);

        ExecutionHistoryPurgeService.PurgeResult result =
                service.deleteBefore(java.time.Instant.now().minusSeconds(86_400));

        org.assertj.core.api.Assertions.assertThat(result.rowsDeleted()).isEqualTo(2);
        org.assertj.core.api.Assertions.assertThat(result.sandboxLogRowsDeleted()).isEqualTo(4);
        org.assertj.core.api.Assertions.assertThat(result.runsAffected()).isEqualTo(1);
    }
}
