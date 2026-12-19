package io.atlas.platform.runtime;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.NativeExecutionAdapter.Disposition;
import io.atlas.platform.contracts.NativeExecutionAdapter.Submission;
import io.atlas.platform.contracts.NativeObservationAdapter.Result;
import io.atlas.platform.contracts.NativeObservationAdapter.Status;
import io.atlas.platform.contracts.WorkerRoute;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** The ledger rules every connector relies on, against real PostgreSQL (needs Docker). */
@Testcontainers(disabledWithoutDocker = true)
class WorkerLedgerTest {
    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    static final WorkerRoute ROUTE = WorkerRoute.of("OPENSHIFT", "test-lane", "CONTAINER_JOB");
    static JdbcTemplate jdbc;
    static WorkerLedger ledger;

    @BeforeAll
    static void setUp() {
        var ds = new DriverManagerDataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        Flyway.configure().dataSource(ds).load().migrate();
        jdbc = new JdbcTemplate(ds);
        ledger = new WorkerLedger(
                jdbc, new TransactionTemplate(new DataSourceTransactionManager(ds)), ROUTE.observationTopic(), 1);
    }

    @Test
    void publishesOnlyNewFactsAndLabelsEvidenceWithTheAdaptersSource() throws Exception {
        ExecutionCommand command = stage();
        WorkerLedger.Attempt pending = claimFor(command);
        assertEquals("PENDING", pending.state());
        ledger.recordSubmission(
                pending,
                new Submission(Disposition.ACKNOWLEDGED, "ns/job/uid", "Created", "job/ns/job"),
                "KUBERNETES_API");
        assertEquals(List.of("SUBMITTING", "SUBMITTED"), published(command));
        assertTrue(payloads(command).getLast().contains("\"source\":\"KUBERNETES_API\""));

        ledger.recordObservation(
                claimFor(command), new Result(Status.NO_CHANGE, "Pending", "job/ns/job"), "KUBERNETES_API");
        ledger.recordObservation(claimFor(command), new Result(Status.RUNNING, "Running", "pod=x"), "KUBERNETES_API");
        ledger.recordObservation(claimFor(command), new Result(Status.RUNNING, "Running", "pod=x"), "KUBERNETES_API");
        ledger.recordObservation(
                claimFor(command), new Result(Status.SUCCEEDED, "Complete", "exit=0"), "KUBERNETES_API");
        assertEquals(List.of("SUBMITTING", "SUBMITTED", "RUNNING", "SUCCEEDED"), published(command));
        assertEquals(List.of(1L, 2L, 3L, 4L), jdbc.queryForList("""
                SELECT o.sequence FROM observation_outbox o JOIN attempt_intent a ON a.id = o.attempt_id
                WHERE a.attempt_id = ? ORDER BY o.sequence""", Long.class, command.attemptId()));
        assertEquals(
                "SUCCEEDED",
                jdbc.queryForObject(
                        "SELECT state FROM attempt_intent WHERE attempt_id = ?", String.class, command.attemptId()));
    }

    @Test
    void aDuplicateDeliveryCreatesNoSecondIntent() throws Exception {
        ObjectNode raw = request();
        ExecutionCommand command = ContractJson.mapper().treeToValue(raw, ExecutionCommand.class);
        ledger.stage(record(raw, 1), raw, command);
        ledger.stage(record(raw, 2), raw, command);
        ObjectNode sameAttempt = raw.deepCopy().put("eventId", UUID.randomUUID().toString());
        ledger.stage(
                record(sameAttempt, 3),
                sameAttempt,
                ContractJson.mapper().treeToValue(sameAttempt, ExecutionCommand.class));
        assertEquals(
                1,
                jdbc.queryForObject(
                        "SELECT count(*) FROM attempt_intent WHERE attempt_id = ?",
                        Integer.class,
                        command.attemptId()));
        assertEquals(List.of("SUBMITTING"), published(command));
    }

    @Test
    void aRefusedCommandAnswersFailedOnceAndIsNeverDispatched() throws Exception {
        ObjectNode raw = request();
        ExecutionCommand command = ContractJson.mapper().treeToValue(raw, ExecutionCommand.class);
        ledger.stage(record(raw, 1), raw, command, "UNKNOWN_DEFINITION");
        ledger.stage(record(raw, 2), raw, command, "UNKNOWN_DEFINITION");
        assertEquals(List.of("FAILED"), published(command));
        String payload = payloads(command).getFirst();
        assertTrue(payload.contains("\"observationKind\":\"SUBMISSION_REJECTED\""), payload);
        assertTrue(payload.contains("\"reference\":\"UNKNOWN_DEFINITION\""), payload);
        assertEquals(
                "FAILED",
                jdbc.queryForObject(
                        "SELECT state FROM attempt_intent WHERE attempt_id = ?", String.class, command.attemptId()));
        for (int i = 0; i < 5; i++) {
            ledger.claim().ifPresent(other -> {
                assertNotEquals(command.attemptId(), other.command().attemptId());
                jdbc.update("UPDATE attempt_intent SET lease_until = NULL WHERE id = ?", other.id());
            });
        }
    }

    // ------------------------------------------------------------------ helpers

    private ExecutionCommand stage() throws Exception {
        ObjectNode raw = request();
        ExecutionCommand command = ContractJson.mapper().treeToValue(raw, ExecutionCommand.class);
        ledger.stage(record(raw, 1), raw, command);
        return command;
    }

    /** Claims this test's attempt, waiting out the ledger's re-observation delay. */
    private WorkerLedger.Attempt claimFor(ExecutionCommand command) throws InterruptedException {
        for (int i = 0; i < 40; i++) {
            var claimed = ledger.claim();
            if (claimed.isPresent() && claimed.get().command().attemptId().equals(command.attemptId())) {
                return claimed.get();
            }
            claimed.ifPresent(other -> jdbc.update( // park other tests' attempts
                    "UPDATE attempt_intent SET lease_until = NULL, available_at = now() + interval '1 hour' WHERE id = ?",
                    other.id()));
            Thread.sleep(100);
        }
        throw new AssertionError("attempt not claimable");
    }

    private List<String> published(ExecutionCommand command) {
        return payloads(command).stream()
                .map(p -> p.replaceAll(".*\"executionStatus\":\"([A-Z_]+)\".*", "$1"))
                .toList();
    }

    private List<String> payloads(ExecutionCommand command) {
        return jdbc.queryForList("""
                SELECT o.payload FROM observation_outbox o JOIN attempt_intent a ON a.id = o.attempt_id
                WHERE a.attempt_id = ? ORDER BY o.sequence""", String.class, command.attemptId());
    }

    private static ObjectNode request() throws Exception {
        var mapper = ContractJson.mapper();
        try (var in = WorkerLedgerTest.class.getResourceAsStream("/fixtures/execution-requested.v1.json")) {
            var node = (ObjectNode) mapper.readTree(in);
            String run = UUID.randomUUID().toString();
            node.put("eventId", UUID.randomUUID().toString())
                    .put("connectorType", "OPENSHIFT")
                    .put("jobType", ROUTE.jobType())
                    .put("jobRunId", run)
                    .put("attemptId", UUID.randomUUID().toString())
                    .put("idempotencyKey", "local:" + run + ":1")
                    .put(
                            "submissionDeadlineAt",
                            java.time.Instant.now().plusSeconds(300).toString());
            node.putObject("route").put("workerId", ROUTE.workerId()).put("routeVersion", 1);
            return node;
        }
    }

    private static ConsumerRecord<String, String> record(ObjectNode raw, long offset) {
        return new ConsumerRecord<>(
                ROUTE.commandTopic(),
                0,
                offset,
                raw.path("tenantId").asText() + ":" + raw.path("jobRunId").asText(),
                raw.toString());
    }
}
