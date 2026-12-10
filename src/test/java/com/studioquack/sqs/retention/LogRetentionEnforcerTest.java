package com.studioquack.sqs.retention;

import com.studioquack.sqs.engine.SqsEngine;
import com.studioquack.sqs.execution.store.ExecutionContextEntity;
import com.studioquack.sqs.execution.store.ExecutionContextRepository;
import org.activiti.engine.runtime.ProcessInstance;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;

import java.sql.Timestamp;
import java.time.OffsetDateTime;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link LogRetentionEnforcer} against the embedded Activiti engine + H2 store, verifying the
 * 30-day self-hosted ceiling keeps running and recent (<30d) runs while purging runs older than 30d.
 */
@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:sqs-retention-reaper-test;DB_CLOSE_DELAY=-1;DB_CLOSE_ON_EXIT=FALSE",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.flyway.enabled=false",
        "otel.sdk.disabled=true",
        "sqs.sandbox.wal-path=${java.io.tmpdir}/sqs-retention-jobs.wal",
        "sqs.orphan-sweeper.enabled=false",
        "sqs.log-retention.enabled=false",
        "sqs.log-retention.default-days=30",
        "sqs.log-retention.max-days=30",
        "sqs.log-retention.engine-default-unlimited=false"
})
@ActiveProfiles("base")
class LogRetentionEnforcerTest {

    private static final String PROCESS_KEY = "RetentionReaperTestProc";
    private static final String RECEIVE_TASK_ID = "rt";
    private static final String BPMN = """
            <?xml version="1.0" encoding="UTF-8"?>
            <definitions xmlns="http://www.omg.org/spec/BPMN/20100524/MODEL"
                         targetNamespace="http://studioquack/test/retention">
              <process id="RetentionReaperTestProc" isExecutable="true">
                <startEvent id="start"/>
                <sequenceFlow id="f1" sourceRef="start" targetRef="rt"/>
                <receiveTask id="rt" name="park"/>
                <sequenceFlow id="f2" sourceRef="rt" targetRef="end"/>
                <endEvent id="end"/>
              </process>
            </definitions>
            """;

    @Autowired private SqsEngine sqsEngine;
    @Autowired private ExecutionContextRepository contextRepository;
    @Autowired private LogRetentionEnforcer enforcer;
    @Autowired private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void deployProcess() {
        sqsEngine.deploy("retention-reaper-test", Map.of("retention-reaper-test.bpmn", BPMN));
    }

    @Test
    void runningKept_agedOver30DaysPurged_under30DaysKept() throws Exception {
        OffsetDateTime oldCdate = OffsetDateTime.now().minusDays(35);

        String running = "wf-run-" + UUID.randomUUID();
        startAndPark(running);
        String runningRow = seedContextRow(running, oldCdate);

        String doneOld = "wf-done-old-" + UUID.randomUUID();
        completeInstance(startAndPark(doneOld));
        backdateEnd(doneOld, 35);
        String doneOldRow1 = seedContextRow(doneOld, oldCdate);
        String doneOldRow2 = seedContextRow(doneOld, oldCdate);

        // 10 days old must NOT be purged on self-hosted (no daily purge; 30-day window).
        String doneTenDays = "wf-done-10d-" + UUID.randomUUID();
        completeInstance(startAndPark(doneTenDays));
        backdateEnd(doneTenDays, 10);
        String doneTenDaysRow = seedContextRow(doneTenDays, OffsetDateTime.now().minusDays(10));

        int deleted = enforcer.enforceWorkflowPolicies();

        assertTrue(deleted >= 2, "runs terminated > 30 days ago are purged");
        assertTrue(contextRepository.existsById(runningRow), "RUNNING instance context MUST NOT be purged");
        assertTrue(contextRepository.existsById(doneTenDaysRow), "a 10-day-old run stays under the 30-day ceiling");
        assertFalse(contextRepository.existsById(doneOldRow1), "over-30-day terminated context purged");
        assertFalse(contextRepository.existsById(doneOldRow2), "over-30-day terminated context purged");
    }

    private ProcessInstance startAndPark(String businessKey) throws InterruptedException {
        ProcessInstance pi = sqsEngine.startLatest(PROCESS_KEY, businessKey, null);
        assertNotNull(pi);
        await(() -> sqsEngine.findUnfinishedWaitExecution(pi.getId(), RECEIVE_TASK_ID) != null);
        return pi;
    }

    private void completeInstance(ProcessInstance pi) throws InterruptedException {
        String parked = sqsEngine.findUnfinishedWaitExecution(pi.getId(), RECEIVE_TASK_ID);
        assertNotNull(parked);
        sqsEngine.trigger(parked, null);
        await(() -> sqsEngine.historicProcessInstances().processInstanceId(pi.getId()).finished().count() > 0);
    }

    private void backdateEnd(String businessKey, int daysAgo) {
        Timestamp end = Timestamp.from(OffsetDateTime.now().minusDays(daysAgo).toInstant());
        int updated = jdbcTemplate.update(
                "update ACT_HI_PROCINST set END_TIME_ = ? where BUSINESS_KEY_ = ?", end, businessKey);
        assertTrue(updated >= 1);
    }

    private String seedContextRow(String workflowExecutionId, OffsetDateTime cdate) {
        String nodeRefId = "node_" + UUID.randomUUID();
        contextRepository.saveAndFlush(ExecutionContextEntity.builder()
                .nodeRefId(nodeRefId)
                .executionId(workflowExecutionId)
                .workflowExecutionId(workflowExecutionId)
                .status("COMPLETED")
                .revision(0)
                .cdate(cdate)
                .udate(cdate)
                .build());
        return nodeRefId;
    }

    private void await(java.util.function.BooleanSupplier cond) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < deadline) {
            if (cond.getAsBoolean()) {
                return;
            }
            Thread.sleep(25);
        }
        assertTrue(cond.getAsBoolean());
    }
}
