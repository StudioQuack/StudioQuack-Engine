package com.studioquack.sqs.engine.quota;

import com.studioquack.sqs.engine.halt.ExecutionHaltGuard;
import com.studioquack.sqs.status.RunLogMode;
import com.studioquack.sqs.status.RunLogModeRegistry;
import org.activiti.engine.delegate.DelegateExecution;
import org.activiti.engine.delegate.event.ActivitiActivityEvent;
import org.activiti.engine.delegate.event.ActivitiEntityEvent;
import org.activiti.engine.delegate.event.ActivitiEventType;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class NodeExecutionCountListenerProbeExemptTest {

    private interface ActivityEntityEvent extends ActivitiActivityEvent, ActivitiEntityEvent {
    }

    @Test
    void integrityProbeRunIsNotMeteredAndDoesNotTriggerHaltGuard() {
        NodeExecutionMeter meter = new NodeExecutionMeter();
        ExecutionHaltGuard haltGuard = mock(ExecutionHaltGuard.class);
        RunLogModeRegistry registry = new RunLogModeRegistry();
        registry.registerIfAbsent("probe-run-1", RunLogMode.METADATA_ONLY);
        registry.markIntegrityProbe("probe-run-1");

        NodeExecutionCountListener listener = new NodeExecutionCountListener(meter, haltGuard);
        ReflectionTestUtils.setField(listener, "runLogModeRegistry", registry);

        DelegateExecution probeExec = mock(DelegateExecution.class);
        when(probeExec.getProcessInstanceBusinessKey()).thenReturn("probe-run-1");
        ActivityEntityEvent probeEvent = mock(ActivityEntityEvent.class);
        when(probeEvent.getType()).thenReturn(ActivitiEventType.ACTIVITY_STARTED);
        when(probeEvent.getActivityId()).thenReturn("node_start");
        when(probeEvent.getEntity()).thenReturn(probeExec);

        listener.onEvent(probeEvent);

        assertEquals(0L, meter.pendingCount());
        verify(haltGuard, never()).onNodeActivation();

        DelegateExecution normalExec = mock(DelegateExecution.class);
        when(normalExec.getProcessInstanceBusinessKey()).thenReturn("real-run-1");
        ActivityEntityEvent normalEvent = mock(ActivityEntityEvent.class);
        when(normalEvent.getType()).thenReturn(ActivitiEventType.ACTIVITY_STARTED);
        when(normalEvent.getActivityId()).thenReturn("node_step1");
        when(normalEvent.getEntity()).thenReturn(normalExec);

        listener.onEvent(normalEvent);

        assertEquals(1L, meter.pendingCount());
        verify(haltGuard).onNodeActivation();
    }
}
