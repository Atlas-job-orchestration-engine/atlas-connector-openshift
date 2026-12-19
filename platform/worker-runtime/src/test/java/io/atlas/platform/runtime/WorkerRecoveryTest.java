package io.atlas.platform.runtime;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.NativeExecutionAdapter;
import io.atlas.platform.contracts.NativeExecutionAdapter.Disposition;
import io.atlas.platform.contracts.NativeExecutionAdapter.Submission;
import io.atlas.platform.contracts.NativeObservationAdapter;
import io.atlas.platform.contracts.NativeObservationAdapter.Result;
import io.atlas.platform.contracts.NativeObservationAdapter.Status;
import io.atlas.platform.contracts.WorkerRoute;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Audit 2026-12-18 remediation, against real PostgreSQL: crash during submit (F-01), RECONCILE (F-02),
 * concurrent batched claims (F-03), ordered batched relay, retention (F-06) and command signatures (F-14).
 */
@Testcontainers(disabledWithoutDocker = true)
class WorkerRecoveryTest {
    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    static final WorkerRoute ROUTE = WorkerRoute.of("OPENSHIFT", "recovery-lane", "CONTAINER_JOB");
    static JdbcTemplate jdbc;
    static WorkerLedger ledger;
    final FakePlatform platform = new FakePlatform();
    WorkerTasks tasks;

    @BeforeAll
    static void database() {
        var ds = new DriverManagerDataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        Flyway.configure().dataSource(ds).load().migrate();
        jdbc = new JdbcTemplate(ds);
        ledger = new WorkerLedger(
                jdbc, new TransactionTemplate(new DataSourceTransactionManager(ds)), ROUTE.observationTopic(), 1, 10);
    }

    @BeforeEach
    void clean() {
        jdbc.execute("TRUNCATE observation_outbox, attempt_intent, command_inbox, control_inbox, command_quarantine");
        tasks = new WorkerTasks(
                ledger,
                platform,
                platform,
                null,
                new StaticListableBeanFactory().getBeanProvider(MeterRegistry.class),
                1,
                4,
                1,
                50,
                50,
                5_000,
                600);
    }

    // ------------------------------------------------------------------ F-01: crash during submit

    @Test
    void aSubmitInterruptedByACrashIsAdoptedByLookupNotReportedUnknown() throws Exception {
        ExecutionCommand command = stage(300);
        crashDuringSubmit(command);
        platform.existing.add(command.attemptId()); // the create had landed before the crash

        tasks.advance();

        assertEquals(List.of("SUBMITTING", "SUBMITTED"), statuses(command));
        assertTrue(lastEvidence(command).contains("found by lookup"));
        assertEquals(0, platform.creates.get(), "recovery must never create blindly");
    }

    @Test
    void aSubmitThatNeverLandedIsSubmittedAgainWithTheSameIdentity() throws Exception {
        ExecutionCommand command = stage(300);
        crashDuringSubmit(command);

        tasks.advance();

        assertEquals(List.of("SUBMITTING", "SUBMITTED"), statuses(command));
        assertEquals(1, platform.creates.get());
    }

    @Test
    void aSubmitThatNeverLandedAndIsPastItsDeadlineFailsAsNotSubmitted() throws Exception {
        ExecutionCommand command = stage(1);
        crashDuringSubmit(command);
        Thread.sleep(1_200);

        tasks.advance();

        assertEquals(List.of("SUBMITTING", "FAILED"), statuses(command));
        assertTrue(lastEvidence(command).contains("NOT_SUBMITTED"));
        assertEquals(0, platform.creates.get());
    }

    @Test
    void anUncertainSubmitIsSettledByLookupNotByASecondBlindCreate() throws Exception {
        ExecutionCommand command = stage(300);
        platform.uncertainCreatesThatLand.set(1); // timeout on create, but the Job exists

        tasks.advance(); // submit -> UNCERTAIN -> lookup later
        assertEquals(List.of("SUBMITTING"), statuses(command));
        dueNow(command);
        tasks.advance(); // DISPATCHING -> lookup -> found

        assertEquals(List.of("SUBMITTING", "SUBMITTED"), statuses(command));
        assertEquals(1, platform.creates.get());
    }

    @Test
    void anAdapterWithoutLookupStillReportsUnknownAsBefore() throws Exception {
        platform.lookupSupported = false;
        ExecutionCommand command = stage(300);
        crashDuringSubmit(command);

        tasks.advance();

        assertEquals(List.of("SUBMITTING", "UNKNOWN"), statuses(command));
        assertTrue(lastEvidence(command).contains("SUBMISSION_LEASE_EXPIRED"));
    }

    // ------------------------------------------------------------------ F-02: RECONCILE

    @Test
    void reconcileTurnsAnUnknownAttemptIntoItsRealOutcome() throws Exception {
        platform.lookupSupported = false;
        ExecutionCommand command = stage(300);
        crashDuringSubmit(command);
        tasks.advance();
        assertEquals("UNKNOWN", state(command));

        platform.lookupSupported = true;
        platform.existing.add(command.attemptId());
        control(command, "RECONCILE");
        assertEquals("RECONCILING", state(command));
        tasks.advance();

        assertEquals(List.of("SUBMITTING", "UNKNOWN", "SUBMITTED"), statuses(command));
        assertTrue(lastEvidence(command).contains("(reconciled)"));
    }

    @Test
    void reconcileOfAnUnknownAttemptThatNeverRanAnswersNotSubmitted() throws Exception {
        platform.lookupSupported = false;
        ExecutionCommand command = stage(300);
        crashDuringSubmit(command);
        tasks.advance();

        platform.lookupSupported = true;
        control(command, "RECONCILE");
        tasks.advance();

        assertEquals(List.of("SUBMITTING", "UNKNOWN", "FAILED"), statuses(command));
        assertTrue(lastEvidence(command).contains("NOT_SUBMITTED"));
        assertEquals(0, platform.creates.get());
    }

    @Test
    void reconcileOfAFinishedAttemptRepeatsItsFinalStatus() throws Exception {
        ExecutionCommand command = stage(300);
        tasks.advance(); // SUBMITTED
        platform.outcome = Status.SUCCEEDED;
        dueNow(command);
        tasks.advance(); // SUCCEEDED

        control(command, "RECONCILE");

        assertEquals(List.of("SUBMITTING", "SUBMITTED", "SUCCEEDED", "SUCCEEDED"), statuses(command));
        assertEquals(List.of(1L, 2L, 3L, 4L), sequences(command));
    }

    @Test
    void reconcileOfAMissingJobWithANativeIdReportsWhatItFindsNow() throws Exception {
        ExecutionCommand command = stage(300);
        tasks.advance(); // SUBMITTED
        platform.outcome = Status.UNKNOWN; // Job vanished
        dueNow(command);
        tasks.advance();
        assertEquals("UNKNOWN", state(command));

        platform.outcome = Status.SUCCEEDED; // it is back / visible again
        control(command, "RECONCILE");
        tasks.advance();

        assertEquals(List.of("SUBMITTING", "SUBMITTED", "UNKNOWN", "SUCCEEDED"), statuses(command));
    }

    // ------------------------------------------------------------------ F-03: concurrent batched claims

    @Test
    void concurrentBatchClaimsNeverHandTheSameAttemptToTwoWorkers() throws Exception {
        for (int i = 0; i < 200; i++) {
            stage(300);
        }
        Set<Long> seen = ConcurrentHashMap.newKeySet();
        AtomicInteger duplicates = new AtomicInteger();
        CountDownLatch go = new CountDownLatch(1);
        List<Thread> workers = new java.util.ArrayList<>();
        for (int t = 0; t < 8; t++) {
            workers.add(Thread.ofPlatform().start(() -> {
                try {
                    go.await();
                    List<WorkerLedger.Attempt> claimed;
                    while (!(claimed = ledger.claim(7)).isEmpty()) {
                        for (var attempt : claimed) {
                            if (!seen.add(attempt.id())) {
                                duplicates.incrementAndGet();
                            }
                        }
                    }
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            }));
        }
        go.countDown();
        for (Thread worker : workers) {
            worker.join();
        }
        assertEquals(0, duplicates.get());
        assertEquals(200, seen.size());
    }

    @Test
    void batchedRelayKeepsEachAttemptsFactsInSequenceOrder() throws Exception {
        ExecutionCommand command = stage(300);
        tasks.advance();
        platform.outcome = Status.SUCCEEDED;
        dueNow(command);
        tasks.advance(); // 3 facts unpublished: 1, 2, 3

        List<Long> order = new java.util.ArrayList<>();
        List<WorkerLedger.Outbound> batch;
        while (!(batch = ledger.claimOutbound(50)).isEmpty()) {
            assertEquals(1, batch.size(), "never two facts of one attempt in the same batch");
            batch.forEach(message -> order.add(jdbc.queryForObject(
                    "SELECT sequence FROM observation_outbox WHERE id = ?", Long.class, message.id())));
            ledger.markPublished(batch);
        }
        assertEquals(List.of(1L, 2L, 3L), order);
    }

    // ------------------------------------------------------------------ F-06: retention

    @Test
    void retentionDeletesOnlyOldFinishedAndFullyPublishedRows() throws Exception {
        ExecutionCommand done = stage(300);
        tasks.advance();
        platform.outcome = Status.SUCCEEDED;
        dueNow(done);
        tasks.advance();
        jdbc.update("UPDATE observation_outbox SET published_at = now()");
        ExecutionCommand running = stage(300);
        jdbc.update("UPDATE attempt_intent SET updated_at = now() - interval '30 days'");
        jdbc.update("UPDATE command_inbox SET received_at = now() - interval '30 days'");

        var deleted = ledger.purge(14, 1);

        assertEquals(1, deleted.get("attempts"));
        assertEquals(2, deleted.get("commands"));
        assertEquals(0, count("SELECT count(*) FROM attempt_intent WHERE attempt_id = '" + done.attemptId() + "'"));
        assertEquals(1, count("SELECT count(*) FROM attempt_intent WHERE attempt_id = '" + running.attemptId() + "'"));
    }

    // ------------------------------------------------------------------ F-14: signatures

    @Test
    void signaturesAreCheckedWhenKeysAreConfigured() {
        byte[] secret = new byte[32];
        new java.security.SecureRandom().nextBytes(secret);
        var signature = CommandSignature.parse("ui-1:" + Base64.getEncoder().encodeToString(secret));
        var record = new ConsumerRecord<>("topic", 0, 0L, "atlas:run-1", "{\"a\":1}");

        assertEquals("UNSIGNED_COMMAND", signature.verify(record));
        record.headers()
                .add(
                        CommandSignature.HEADER,
                        CommandSignature.header("ui-1", secret, "atlas:run-1", "{\"a\":1}")
                                .getBytes(StandardCharsets.UTF_8));
        assertNull(signature.verify(record));

        var tampered = new ConsumerRecord<>("topic", 0, 1L, "atlas:run-1", "{\"a\":2}");
        tampered.headers().add(record.headers().lastHeader(CommandSignature.HEADER));
        assertEquals("INVALID_SIGNATURE", signature.verify(tampered));
        assertNull(CommandSignature.parse("").verify(tampered), "no keys configured: not required");
        assertThrows(
                IllegalStateException.class,
                () -> CommandSignature.parse("short:" + Base64.getEncoder().encodeToString(new byte[8])));
    }

    // ------------------------------------------------------------------ helpers

    /** Simulates a worker that claimed the attempt (PENDING -> DISPATCHING) and died before recording. */
    private void crashDuringSubmit(ExecutionCommand command) {
        var claimed = ledger.claim();
        assertTrue(claimed.isPresent());
        assertEquals(command.attemptId(), claimed.get().command().attemptId());
        jdbc.update(
                "UPDATE attempt_intent SET lease_until = now() - interval '1 second' WHERE id = ?",
                claimed.get().id());
    }

    private void dueNow(ExecutionCommand command) {
        jdbc.update(
                "UPDATE attempt_intent SET available_at = now(), lease_until = NULL WHERE attempt_id = ?",
                command.attemptId());
    }

    private ExecutionCommand stage(int deadlineSeconds) throws Exception {
        ObjectNode raw = request(deadlineSeconds);
        ExecutionCommand command = ContractJson.mapper().treeToValue(raw, ExecutionCommand.class);
        ledger.stage(record(raw), raw, command);
        return command;
    }

    private void control(ExecutionCommand command, String action) throws Exception {
        ObjectNode raw = (ObjectNode) ContractJson.mapper().valueToTree(command);
        raw.put("eventId", UUID.randomUUID().toString())
                .put("eventType", ExecutionCommand.CONTROL)
                .put("controlAction", action)
                .put("controlRequestId", UUID.randomUUID().toString());
        ExecutionCommand control = ContractJson.mapper().treeToValue(raw, ExecutionCommand.class);
        ledger.stage(record(raw), raw, control);
    }

    private static final AtomicInteger OFFSETS = new AtomicInteger();

    private static ConsumerRecord<String, String> record(ObjectNode raw) {
        return new ConsumerRecord<>(
                ROUTE.commandTopic(),
                0,
                OFFSETS.incrementAndGet(),
                raw.path("tenantId").asText() + ":" + raw.path("jobRunId").asText(),
                raw.toString());
    }

    private static ObjectNode request(int deadlineSeconds) throws Exception {
        var mapper = ContractJson.mapper();
        try (var in = WorkerRecoveryTest.class.getResourceAsStream("/fixtures/execution-requested.v1.json")) {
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
                            Instant.now().plusSeconds(deadlineSeconds).toString());
            node.putObject("route").put("workerId", ROUTE.workerId()).put("routeVersion", 1);
            return node;
        }
    }

    private String state(ExecutionCommand command) {
        return jdbc.queryForObject(
                "SELECT state FROM attempt_intent WHERE attempt_id = ?", String.class, command.attemptId());
    }

    private List<String> statuses(ExecutionCommand command) {
        return payloads(command).stream()
                .map(p -> p.replaceAll(".*\"executionStatus\":\"([A-Z_]+)\".*", "$1"))
                .toList();
    }

    private List<Long> sequences(ExecutionCommand command) {
        return jdbc.queryForList("""
                SELECT o.sequence FROM observation_outbox o JOIN attempt_intent a ON a.id = o.attempt_id
                WHERE a.attempt_id = ? ORDER BY o.sequence""", Long.class, command.attemptId());
    }

    private String lastEvidence(ExecutionCommand command) {
        return payloads(command).getLast().replaceAll(".*\"reference\":\"([^\"]*)\".*", "$1");
    }

    private List<String> payloads(ExecutionCommand command) {
        return jdbc.queryForList("""
                SELECT o.payload FROM observation_outbox o JOIN attempt_intent a ON a.id = o.attempt_id
                WHERE a.attempt_id = ? ORDER BY o.sequence""", String.class, command.attemptId());
    }

    private long count(String sql) {
        return jdbc.queryForObject(sql, Long.class);
    }

    /** A platform with deterministic identities: creating the same attempt twice is idempotent. */
    static final class FakePlatform implements NativeExecutionAdapter, NativeObservationAdapter {
        final Set<String> existing = Collections.synchronizedSet(new HashSet<>());
        final AtomicInteger creates = new AtomicInteger();
        final AtomicInteger uncertainCreatesThatLand = new AtomicInteger();
        volatile boolean lookupSupported = true;
        volatile Status outcome = Status.NO_CHANGE;

        @Override
        public String evidenceSource() {
            return "FAKE_API";
        }

        @Override
        public Submission submit(ExecutionCommand command) {
            if (existing.contains(command.attemptId())) {
                return found(command, "adopted, already exists");
            }
            creates.incrementAndGet();
            existing.add(command.attemptId());
            if (uncertainCreatesThatLand.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                return new Submission(Disposition.UNCERTAIN, null, null, "SUBMIT_OUTCOME_UNKNOWN after timeout");
            }
            return found(command, "created");
        }

        @Override
        public Optional<Submission> lookup(ExecutionCommand command) {
            if (!lookupSupported) {
                return NativeExecutionAdapter.super.lookup(command);
            }
            return existing.contains(command.attemptId())
                    ? Optional.of(found(command, "found by lookup"))
                    : Optional.empty();
        }

        private static Submission found(ExecutionCommand command, String how) {
            return new Submission(Disposition.ACKNOWLEDGED, "ns/" + command.attemptId() + "/uid", "Created", how);
        }

        @Override
        public Result observe(ExecutionCommand command, String nativeId, String lastStatus, boolean cancelRequested) {
            return switch (outcome) {
                case NO_CHANGE -> new Result(Status.NO_CHANGE, "Pending", "pending");
                case UNKNOWN -> new Result(Status.UNKNOWN, "NotFound", "missing or replaced");
                default -> new Result(outcome, outcome.name(), "exit=0");
            };
        }
    }
}
