package com.studioquack.sqs.engine.halt;

import com.studioquack.sqs.engine.timer.TimerStartRunLauncher;
import com.studioquack.sqs.engine.update.WorkIntakeGate;
import lombok.extern.slf4j.Slf4j;
import org.activiti.engine.impl.interceptor.CommandContext;
import org.activiti.engine.impl.jobexecutor.JobHandler;
import org.activiti.engine.impl.jobexecutor.TimerStartEventJobHandler;
import org.activiti.engine.impl.persistence.entity.ExecutionEntity;
import org.activiti.engine.impl.persistence.entity.JobEntity;
import org.activiti.engine.impl.persistence.entity.TimerJobEntity;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Date;

/**
 * Replaces Activiti's {@code timer-start-event} handler. While the engine is halted (offline,
 * limits exceeded, or work intake closed by disk-full/update) the job does not start a process:
 * repeating timers keep their next scheduled cycle, while one-shot timers reschedule 60s forward
 * instead of being permanently dropped.
 */
@Slf4j
@Component
public class ExecutionHaltTimerStartJobHandler implements JobHandler {

    private static final long ONE_SHOT_DEFER_SECONDS = 60L;

    private final ExecutionHaltGuard haltGuard;
    private final TimerStartRunLauncher launcher;
    private final WorkIntakeGate workIntakeGate;

    public ExecutionHaltTimerStartJobHandler(ExecutionHaltGuard haltGuard,
                                             TimerStartRunLauncher launcher) {
        this(haltGuard, launcher, null);
    }

    @Autowired
    public ExecutionHaltTimerStartJobHandler(ExecutionHaltGuard haltGuard,
                                             TimerStartRunLauncher launcher,
                                             @Autowired(required = false) WorkIntakeGate workIntakeGate) {
        this.haltGuard = haltGuard;
        this.launcher = launcher;
        this.workIntakeGate = workIntakeGate;
    }

    @Override
    public String getType() {
        return TimerStartEventJobHandler.TYPE;
    }

    @Override
    public void execute(JobEntity job, String configuration, ExecutionEntity execution, CommandContext commandContext) {
        ExecutionHaltGuard.Mode mode = haltGuard.mode();
        boolean intakeClosed = workIntakeGate != null && !workIntakeGate.isAccepting();
        if (mode != ExecutionHaltGuard.Mode.ACTIVE || intakeClosed) {
            if (isOneShotTimer(job) && commandContext != null) {
                rescheduleOneShotTimer(job, configuration, commandContext);
                log.info("execution-halt: one-shot timer start deferred {}s (mode={} intakeClosed={})",
                        ONE_SHOT_DEFER_SECONDS, mode, intakeClosed);
            } else {
                log.info("execution-halt: timer start skipped (mode={} intakeClosed={})", mode, intakeClosed);
            }
            return;
        }
        launcher.start(job, configuration, commandContext);
    }

    private static boolean isOneShotTimer(JobEntity job) {
        return job != null && (job.getRepeat() == null || job.getRepeat().isBlank());
    }

    private static void rescheduleOneShotTimer(JobEntity job,
                                               String configuration,
                                               CommandContext commandContext) {
        TimerJobEntity rescheduled = commandContext.getTimerJobEntityManager().create();
        rescheduled.setJobType(JobEntity.JOB_TYPE_TIMER);
        rescheduled.setJobHandlerType(job.getJobHandlerType());
        rescheduled.setJobHandlerConfiguration(configuration);
        rescheduled.setProcessDefinitionId(job.getProcessDefinitionId());
        rescheduled.setTenantId(job.getTenantId());
        rescheduled.setExclusive(job.isExclusive());
        rescheduled.setRetries(Math.max(1, job.getRetries()));
        rescheduled.setDuedate(Date.from(Instant.now().plusSeconds(ONE_SHOT_DEFER_SECONDS)));
        commandContext.getJobManager().scheduleTimerJob(rescheduled);
    }
}
