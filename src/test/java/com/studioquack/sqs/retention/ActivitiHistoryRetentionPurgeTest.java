package com.studioquack.sqs.retention;

import com.studioquack.sqs.engine.SqsEngine;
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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:sqs-activiti-history-retention-test;DB_CLOSE_DELAY=-1;DB_CLOSE_ON_EXIT=FALSE",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.flyway.enabled=false",
        "otel.sdk.disabled=true",
        "sqs.sandbox.wal-path=${java.io.tmpdir}/sqs-activiti-history-retention-jobs.wal",
        "sqs.orphan-sweeper.enabled=false",
        "sqs.log-retention.enabled=false",
        "sqs.log-retention.default-days=30",
        "sqs.log-retention.max-days=30",
        "sqs.log-retention.engine-default-unlimited=false"
})
@ActiveProfiles("base")
class ActivitiHistoryRetentionPurgeTest {

    private static final String PROCESS_KEY = "ActivitiHistoryRetentionTestProc";
    private static final String RECEIVE_TASK_ID = "rt";
    private static final String BPMN = """
            <?xml version="1.0" encoding="UTF-8"?>
            <definitions xmlns="http://www.omg.org/spec/BPMN/20100524/MODEL"
                         targetNamespace="http://studioquack/test/retention">
              <process id="ActivitiHistoryRetentionTestProc" isExecutable="true">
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
        sqsEngine.deploy("activiti-history-retention-test", Map.of("activiti-history-retention-test.bpmn", BPMN));
    }

    @Test
    void agedTerminatedRun_losesItsActivitiHistoryWithItsContext_runningKeepsBoth() throws Exception {
        OffsetDateTime oldCdate = OffsetDateTime.now().minusDays(35);

        String doneOld = "wf-hist-done-" + UUID.randomUUID();
        completeInstance(startAndPark(doneOld));
        backdateEnd(doneOld, 35);
        seedContextRow(doneOld, oldCdate);

        String running = "wf-hist-running-" + UUID.randomUUID();
        startAndPark(running);
        seedContextRow(running, oldCdate);

        assertTrue(countHistory(doneOld) > 0);
        assertTrue(countHistory(running) > 0);

        int deleted = enforcer.enforceWorkflowPolicies();

        assertTrue(deleted >= 1);
        assertEquals(0, countHistory(doneOld));
        assertTrue(countHistory(running) > 0);
        assertEquals(0, countContextRows(doneOld));
        assertEquals(1, countContextRows(running));
    }

    @Test
    void orphanedHistoryOlderThan30Days_isPurged_recentHistoryKept() throws Exception {
        String orphanOld = "wf-hist-orphan-old-" + UUID.randomUUID();
        completeInstance(startAndPark(orphanOld));
        backdateEnd(orphanOld, 35);

        String recentWithLogs = "wf-hist-recent-" + UUID.randomUUID();
        completeInstance(startAndPark(recentWithLogs));
        backdateEnd(recentWithLogs, 10);
        seedContextRow(recentWithLogs, OffsetDateTime.now().minusDays(10));

        assertTrue(countHistory(orphanOld) > 0);

        enforcer.enforceWorkflowPolicies();

        assertEquals(0, countHistory(orphanOld));
        assertTrue(countHistory(recentWithLogs) > 0);
        assertEquals(1, countContextRows(recentWithLogs));
    }

    private long countHistory(String businessKey) {
        Long proc = jdbcTemplate.queryForObject(
                "select count(*) from ACT_HI_PROCINST where BUSINESS_KEY_ = ?", Long.class, businessKey);
        Long acts = jdbcTemplate.queryForObject(
                "select count(*) from ACT_HI_ACTINST where PROC_INST_ID_ in "
                        + "(select PROC_INST_ID_ from ACT_HI_PROCINST where BUSINESS_KEY_ = ?)",
                Long.class, businessKey);
        return (proc == null ? 0 : proc) + (acts == null ? 0 : acts);
    }

    private long countContextRows(String workflowExecutionId) {
        return contextRepository.findAll().stream()
                .filter(e -> workflowExecutionId.equals(e.getWorkflowExecutionId()))
                .count();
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

    private void seedContextRow(String workflowExecutionId, OffsetDateTime cdate) {
        contextRepository.saveAndFlush(com.studioquack.sqs.execution.store.ExecutionContextEntity.builder()
                .nodeRefId("node_" + UUID.randomUUID())
                .executionId(workflowExecutionId)
                .workflowExecutionId(workflowExecutionId)
                .status("COMPLETED")
                .revision(0)
                .cdate(cdate)
                .udate(cdate)
                .build());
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
