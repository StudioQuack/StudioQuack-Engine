package com.studioquack.sqs.retention;

import com.studioquack.sqs.engine.SqsEngine;
import com.studioquack.sqs.entitlement.EntitlementsHolder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.OffsetDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class LogRetentionDiskWatermarkTest {

    private ExecutionHistoryRetentionRepository repo;
    private EntitlementsHolder entitlements;
    private SqsEngine engine;
    private DiskSpaceProbe probe;

    @BeforeEach
    void setUp() {
        repo = mock(ExecutionHistoryRetentionRepository.class);
        entitlements = mock(EntitlementsHolder.class);
        engine = mock(SqsEngine.class);
        probe = mock(DiskSpaceProbe.class);
    }

    private LogRetentionEnforcer enforcer(boolean diskEnabled, int highWatermarkPercent,
                                          long minRetentionHours, int maxRetentionDays) {
        return new LogRetentionEnforcer(repo, entitlements, engine, probe,
                true, diskEnabled, highWatermarkPercent, minRetentionHours, maxRetentionDays);
    }

    @Test
    void unlimitedTier_neverDeletesToMakeRoom_evenAboveTheWatermark() {
        when(probe.usageRatio()).thenReturn(0.99);

        assertEquals(0, enforcer(true, 90, 24, -1).enforceDiskWatermark());
        verifyNoInteractions(repo);
    }

    @Test
    void disabled_isNoOp_andNeverProbes() {
        int deleted = enforcer(false, 90, 24, 30).enforceDiskWatermark();
        assertEquals(0, deleted);
        verifyNoInteractions(probe);
        verifyNoInteractions(repo);
    }

    @Test
    void belowHighWatermark_doesNothing() {
        when(probe.usageRatio()).thenReturn(0.50);
        int deleted = enforcer(true, 90, 24, 30).enforceDiskWatermark();
        assertEquals(0, deleted);
        verify(repo, never()).findDistinctWorkflowExecutionIdsCreatedBefore(any());
    }

    @Test
    void usageUnknown_doesNothing() {
        when(probe.usageRatio()).thenReturn(-1.0);
        when(probe.path()).thenReturn("/data");
        int deleted = enforcer(true, 90, 24, 30).enforceDiskWatermark();
        assertEquals(0, deleted);
        verify(repo, never()).deleteByWorkflowExecutionIdIn(any());
    }

    @Test
    void aboveHighWatermark_shedsTerminatedRunsOlderThanFloor_keepsLiveRun() {
        when(probe.usageRatio()).thenReturn(0.95);
        when(probe.usagePercent()).thenReturn(70);
        when(probe.path()).thenReturn("/data");

        when(repo.findDistinctWorkflowExecutionIdsCreatedBefore(any(OffsetDateTime.class)))
                .thenReturn(List.of("run-old", "run-live"));
        when(engine.allInstancesTerminatedBefore(eq("run-old"), any())).thenReturn(true);
        when(engine.allInstancesTerminatedBefore(eq("run-live"), any())).thenReturn(false);
        when(repo.deleteByWorkflowExecutionIdIn(any())).thenReturn(3);

        int deleted = enforcer(true, 90, 24, 30).enforceDiskWatermark();

        assertEquals(3, deleted);
        verify(repo).deleteByWorkflowExecutionIdIn(argThat(list ->
                list.contains("run-old") && !list.contains("run-live")));
    }
}
