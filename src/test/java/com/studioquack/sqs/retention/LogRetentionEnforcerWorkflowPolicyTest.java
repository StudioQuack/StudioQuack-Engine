package com.studioquack.sqs.retention;

import com.studioquack.sqs.command.store.DeployedDefinitionEntity;
import com.studioquack.sqs.command.store.DeployedDefinitionRepository;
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
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Per-workflow retention deletes only finished runs of the targeted workflow that are past the window.
 */
@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:sqs-wf-policy;DB_CLOSE_DELAY=-1;DB_CLOSE_ON_EXIT=FALSE",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.flyway.enabled=false",
        "otel.sdk.disabled=true",
        "sqs.sandbox.wal-path=${java.io.tmpdir}/sqs-wf-policy.wal",
        "sqs.orphan-sweeper.enabled=false",
        "sqs.log-retention.enabled=false",
        "sqs.log-retention.default-days=30",
        "sqs.log-retention.engine-default-unlimited=false"
})
@ActiveProfiles("base")
class LogRetentionEnforcerWorkflowPolicyTest {

    private static final String PROCESS_KEY = "WorkflowPolicyPurgeProc";
    private static final String RECEIVE_TASK_ID = "rt";
    private static final String BPMN = """
            <?xml version="1.0" encoding="UTF-8"?>
            <definitions xmlns="http://www.omg.org/spec/BPMN/20100524/MODEL"
                         targetNamespace="http://studioquack/test/retention-policy">
              <process id="WorkflowPolicyPurgeProc" isExecutable="true">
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
    @Autowired private WorkflowRetentionPurge purge;
    @Autowired private DeployedDefinitionRepository definitions;
    @Autowired private PurgedRunTombstoneRepository tombstones;
    @Autowired private JdbcTemplate jdbc;

    @BeforeEach
    void deployProcess() {
        sqsEngine.deploy("workflow-policy-purge", Map.of("workflow-policy-purge.bpmn", BPMN));
        ReflectionTestUtils.setField(purge, "engineDefaultUnlimited", false);
    }

    @Test
    void daysPolicyPurgesOnlyExpiredTerminatedRunsOfTheTargetWorkflow() throws Exception {
        String workflowId = "wf-" + UUID.randomUUID();
        String otherId = "wf-other-" + UUID.randomUUID();
        savePolicy(workflowId, "DAYS", 7, false);
        String chatId = "msg-" + UUID.randomUUID();
        jdbc.update("insert into conversation_message (id, conversation_id, role, attachments_json, created_at) "
                        + "values (?,?,?,?,current_timestamp)",
                chatId, "conv-1", "user", "[{\"name\":\"clip\"}]");
        int chatsBefore = jdbc.queryForObject("select count(*) from conversation_message", Integer.class);

        List<Seed> expired = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            expired.add(seedFinished(workflowId, 10));
        }
        List<Seed> recent = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            recent.add(seedFinished(workflowId, 1));
        }
        Seed running = seedRunning(workflowId);
        List<Seed> other = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            other.add(seedFinished(otherId, 10));
        }

        int deleted = enforcer.purgeForWorkflow(workflowId, "POST_DEPLOY");

        assertTrue(deleted >= 3, "expired runs of the target workflow are removed");
        for (Seed seed : expired) {
            assertFalse(contextRepository.existsById(seed.nodeRefId()), seed.runId);
            assertEquals(0, countSandbox(seed.runId));
            assertEquals(0, countHistory(seed.runId));
            assertTrue(tombstones.findById(seed.runId).isPresent(), seed.runId);
        }
        for (Seed seed : recent) {
            assertTrue(contextRepository.existsById(seed.nodeRefId()), seed.runId);
            assertEquals(1, countSandbox(seed.runId));
            assertFalse(tombstones.findById(seed.runId).isPresent());
        }
        assertTrue(contextRepository.existsById(running.nodeRefId()), "a running instance stays");
        for (Seed seed : other) {
            assertTrue(contextRepository.existsById(seed.nodeRefId()), "another workflow stays");
            assertEquals(1, countSandbox(seed.runId));
        }
        assertEquals(chatsBefore, jdbc.queryForObject("select count(*) from conversation_message", Integer.class));
        assertEquals(1, jdbc.queryForObject(
                "select count(*) from conversation_message where id = ?", Integer.class, chatId));
    }

    @Test
    void engineDefaultUnlimitedDeletesNothing() throws Exception {
        ReflectionTestUtils.setField(purge, "engineDefaultUnlimited", true);
        ReflectionTestUtils.setField(purge, "maxRetentionDays", -1);
        String workflowId = "wf-default-" + UUID.randomUUID();
        savePolicy(workflowId, "ENGINE_DEFAULT", null, false);
        Seed old = seedFinished(workflowId, 40);
        assertEquals(0, enforcer.purgeForWorkflow(workflowId, "SCHEDULED"));
        assertTrue(contextRepository.existsById(old.nodeRefId()));
        assertFalse(tombstones.findById(old.runId).isPresent());
    }

    @Test
    void explicitSevenDayPolicyOnAnUnlimitedEngineStillDeletesExpiredRuns() throws Exception {
        ReflectionTestUtils.setField(purge, "engineDefaultUnlimited", true);
        ReflectionTestUtils.setField(purge, "maxRetentionDays", -1);
        String workflowId = "wf-finite-" + UUID.randomUUID();
        savePolicy(workflowId, "DAYS", 7, false);
        Seed old = seedFinished(workflowId, 10);
        Seed young = seedFinished(workflowId, 1);
        assertTrue(enforcer.purgeForWorkflow(workflowId, "POST_DEPLOY") >= 1);
        assertFalse(contextRepository.existsById(old.nodeRefId()));
        assertTrue(contextRepository.existsById(young.nodeRefId()));
        assertTrue(tombstones.findById(old.runId).isPresent());
    }

    @Test
    void legalHoldDeletesNothing() throws Exception {
        ReflectionTestUtils.setField(purge, "maxRetentionDays", 30);
        String workflowId = "wf-hold-" + UUID.randomUUID();
        savePolicy(workflowId, "DAYS", 7, true);
        Seed old = seedFinished(workflowId, 30);
        assertEquals(0, enforcer.purgeForWorkflow(workflowId, "POST_DEPLOY"));
        assertTrue(contextRepository.existsById(old.nodeRefId()));
        assertFalse(tombstones.findById(old.runId).isPresent());
    }

    @Test
    void engineDefaultThirtyDaysDeletesOnlyOlderFinishedRuns() throws Exception {
        ReflectionTestUtils.setField(purge, "engineDefaultUnlimited", false);
        ReflectionTestUtils.setField(purge, "maxRetentionDays", 30);
        String workflowId = "wf-30-" + UUID.randomUUID();
        savePolicy(workflowId, "ENGINE_DEFAULT", null, false);
        Seed old = seedFinished(workflowId, 40);
        Seed young = seedFinished(workflowId, 5);
        assertTrue(enforcer.purgeForWorkflow(workflowId, "SCHEDULED") >= 1);
        assertFalse(contextRepository.existsById(old.nodeRefId()));
        assertTrue(contextRepository.existsById(young.nodeRefId()));
    }

    @Test
    void selfHostedClampsUnlimitedAndLongPoliciesToThirtyDaysAndPurgesUnregisteredRuns() throws Exception {
        ReflectionTestUtils.setField(purge, "engineDefaultUnlimited", false);
        ReflectionTestUtils.setField(purge, "maxRetentionDays", 30);
        String unlimitedWf = "wf-unlim-" + UUID.randomUUID();
        savePolicy(unlimitedWf, "UNLIMITED", null, false);
        Seed oldUnlimited = seedFinished(unlimitedWf, 35);
        Seed youngUnlimited = seedFinished(unlimitedWf, 20);

        String longDaysWf = "wf-long-" + UUID.randomUUID();
        savePolicy(longDaysWf, "DAYS", 90, false);
        Seed oldLong = seedFinished(longDaysWf, 35);
        Seed youngLong = seedFinished(longDaysWf, 25);

        String undeployedWf = "wf-undeployed-" + UUID.randomUUID();
        Seed oldUndeployed = seedFinished(undeployedWf, 35);
        Seed youngUndeployed = seedFinished(undeployedWf, 15);

        assertTrue(enforcer.enforceWorkflowPolicies() >= 3);
        assertFalse(contextRepository.existsById(oldUnlimited.nodeRefId()));
        assertTrue(contextRepository.existsById(youngUnlimited.nodeRefId()));
        assertFalse(contextRepository.existsById(oldLong.nodeRefId()));
        assertTrue(contextRepository.existsById(youngLong.nodeRefId()));
        assertFalse(contextRepository.existsById(oldUndeployed.nodeRefId()));
        assertTrue(contextRepository.existsById(youngUndeployed.nodeRefId()));
        assertTrue(tombstones.findById(oldUnlimited.runId).isPresent());
        assertTrue(tombstones.findById(oldUndeployed.runId).isPresent());

        // Real H2 tombstone lookup via RunDetailsSupport must resolve retention_summary without error.
        Object tombstone = ReflectionTestUtils.invokeMethod(
                Class.forName("com.studioquack.sqs.command.RunDetailsSupport"),
                "tombstone", jdbc, oldUnlimited.runId);
        assertNotNull(tombstone, "RunDetailsSupport.tombstone must read purged_run_tombstone on H2");
    }

    @Test
    void unlimitedTierHonorsUnlimitedPolicy() throws Exception {
        ReflectionTestUtils.setField(purge, "engineDefaultUnlimited", true);
        ReflectionTestUtils.setField(purge, "maxRetentionDays", -1);
        String wf = "wf-pro-unlim-" + UUID.randomUUID();
        savePolicy(wf, "UNLIMITED", null, false);
        Seed old = seedFinished(wf, 60);

        assertEquals(0, enforcer.purgeForWorkflow(wf, "SCHEDULED"));
        assertTrue(contextRepository.existsById(old.nodeRefId()));
        assertFalse(tombstones.findById(old.runId).isPresent());
    }

    @Test
    void purgeSourceDoesNotNameConversationMessages() throws Exception {
        String src = Files.readString(Path.of("src/main/java/com/studioquack/sqs/retention/WorkflowRetentionPurge.java"));
        assertFalse(src.contains("conversation_message"));
    }

    private void savePolicy(String workflowId, String mode, Integer value, boolean legalHold) {
        DeployedDefinitionEntity row = new DeployedDefinitionEntity();
        row.setWorkflowId(workflowId);
        row.setRetentionMode(mode);
        row.setRetentionValue(value);
        row.setPurgeOnDeploy(true);
        row.setLegalHoldActive(legalHold);
        row.setIncludeActivitiHistory(true);
        row.setCdate(OffsetDateTime.now());
        definitions.saveAndFlush(row);
    }

    private Seed seedRunning(String workflowId) throws Exception {
        String runId = "run-" + UUID.randomUUID();
        startAndPark(runId);
        return new Seed(runId, seedContext(workflowId, runId));
    }

    private Seed seedFinished(String workflowId, int daysAgo) throws Exception {
        String runId = "run-" + UUID.randomUUID();
        completeInstance(startAndPark(runId));
        backdateEnd(runId, daysAgo);
        String nodeRef = seedContext(workflowId, runId);
        jdbc.update("insert into sandbox_log (id, workflow_execution_id, node_id, status, cdate) values (?,?,?,?,?)",
                "slog-" + UUID.randomUUID(), runId, "n1", "COMPLETED",
                Timestamp.from(OffsetDateTime.now().minusDays(daysAgo).toInstant()));
        return new Seed(runId, nodeRef);
    }

    private String seedContext(String workflowId, String runId) {
        String nodeRefId = "node_" + UUID.randomUUID();
        contextRepository.saveAndFlush(ExecutionContextEntity.builder()
                .nodeRefId(nodeRefId)
                .executionId(runId)
                .workflowExecutionId(runId)
                .workflowId(workflowId)
                .status("COMPLETED")
                .revision(0)
                .cdate(OffsetDateTime.now().minusDays(40))
                .udate(OffsetDateTime.now().minusDays(40))
                .build());
        return nodeRefId;
    }

    private int countHistory(String runId) {
        Integer n = jdbc.queryForObject(
                "select count(*) from ACT_HI_PROCINST where BUSINESS_KEY_ = ?", Integer.class, runId);
        return n == null ? 0 : n;
    }

    private int countSandbox(String runId) {
        Integer n = jdbc.queryForObject(
                "select count(*) from sandbox_log where workflow_execution_id = ?", Integer.class, runId);
        return n == null ? 0 : n;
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
        int updated = jdbc.update("update ACT_HI_PROCINST set END_TIME_ = ? where BUSINESS_KEY_ = ?", end, businessKey);
        assertTrue(updated >= 1);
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

    private record Seed(String runId, String nodeRefId) {
    }
}
