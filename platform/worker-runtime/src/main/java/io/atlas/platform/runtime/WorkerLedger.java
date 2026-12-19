package io.atlas.platform.runtime;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.ExecutionObservation;
import io.atlas.platform.contracts.ExecutionObservation.Evidence;
import io.atlas.platform.contracts.NativeExecutionAdapter.Submission;
import io.atlas.platform.contracts.NativeObservationAdapter;
import io.atlas.platform.contracts.NativeObservationAdapter.Result;
import java.sql.Array;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The agent's durable state: inbox, attempt intents, outbox, quarantine. Every write that changes an attempt
 * requires the claimant's fence and a live lease, so a stalled or partitioned worker can never overwrite a
 * newer claimant's result. Times that decide outcomes (leases, deadlines) come from the database clock.
 */
final class WorkerLedger {
    static final Set<String> FINAL = Set.of("SUCCEEDED", "FAILED", "TIMED_OUT", "CANCELLED", "UNKNOWN");

    private final ObjectMapper mapper = ContractJson.mapper();
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;
    private final String observationTopic;
    private final long pollSeconds;
    private final long leaseSeconds;

    /** One claimed attempt. {@code dbNow} is the database clock at claim time. */
    record Attempt(
            long id,
            ExecutionCommand command,
            String state,
            String nativeId,
            long sequence,
            long fence,
            boolean cancelRequested,
            Instant dbNow) {
        Attempt(
                long id,
                ExecutionCommand command,
                String state,
                String nativeId,
                long sequence,
                long fence,
                boolean cancelRequested) {
            this(id, command, state, nativeId, sequence, fence, cancelRequested, Instant.now());
        }

        boolean deadlinePassed() {
            return !dbNow.isBefore(command.submissionDeadlineAt());
        }
    }

    record Outbound(long id, long fence, String topic, String key, String payload) {}

    @Autowired
    WorkerLedger(
            JdbcTemplate jdbc,
            TransactionTemplate transaction,
            @Value("${atlas.worker.observation-topic}") String observationTopic,
            @Value("${atlas.worker.poll-interval-seconds:2}") long pollSeconds,
            @Value("${atlas.worker.lease-seconds:30}") long leaseSeconds) {
        this.jdbc = jdbc;
        this.transaction = transaction;
        this.observationTopic = observationTopic;
        this.pollSeconds = Math.max(1, pollSeconds);
        this.leaseSeconds = Math.max(10, leaseSeconds);
    }

    WorkerLedger(JdbcTemplate jdbc, TransactionTemplate transaction, String observationTopic, long pollSeconds) {
        this(jdbc, transaction, observationTopic, pollSeconds, 30);
    }

    // ------------------------------------------------------------------ intake

    void stage(ConsumerRecord<String, String> record, JsonNode raw, ExecutionCommand command) {
        stage(record, raw, command, null);
    }

    /**
     * Makes a command durable. With a {@code refusal} (the worker will not run it) the attempt is
     * recorded as FAILED at once and its only observation is {@code SUBMISSION_REJECTED}, so Atlas
     * gets an answer; a redelivery is deduplicated exactly like an accepted command.
     */
    void stage(ConsumerRecord<String, String> record, JsonNode raw, ExecutionCommand command, String refusal) {
        transaction.executeWithoutResult(status -> {
            String eventFingerprint = ContractJson.fingerprint(mapper, raw);
            int inserted = jdbc.update("""
                    INSERT INTO command_inbox (tenant_id, event_id, fingerprint) VALUES (?, ?, ?)
                    ON CONFLICT DO NOTHING
                    """, command.tenantId(), command.eventId(), eventFingerprint);
            if (inserted == 0) {
                String previous = jdbc.queryForObject("""
                        SELECT fingerprint FROM command_inbox WHERE tenant_id = ? AND event_id = ?
                        """, String.class, command.tenantId(), command.eventId());
                if (!eventFingerprint.equals(previous)) {
                    quarantine(record, "CONFLICTING_EVENT_ID");
                }
                return;
            }

            String binding = ContractJson.fingerprint(mapper, mapper.valueToTree(command.attemptBinding()));
            if (command.requestsExecution()) {
                stageAttempt(record, raw, command, binding, refusal);
            } else {
                stageControl(record, command, binding);
            }
        });
    }

    private void stageAttempt(
            ConsumerRecord<String, String> record,
            JsonNode raw,
            ExecutionCommand command,
            String binding,
            String refusal) {
        ObjectNode equivalent = raw.deepCopy();
        equivalent.remove(List.of("eventId", "occurredAt", "correlationId", "causationId"));
        String fingerprint = ContractJson.fingerprint(mapper, equivalent);
        var created = jdbc.query(
                """
                INSERT INTO attempt_intent (tenant_id, job_run_id, attempt_id, idempotency_key,
                                            fingerprint, binding, command_json, state)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING RETURNING id
                """,
                (row, index) -> row.getLong(1),
                command.tenantId(),
                command.jobRunId(),
                command.attemptId(),
                command.idempotencyKey(),
                fingerprint,
                binding,
                serialize(command),
                refusal == null ? "PENDING" : "FAILED");
        if (!created.isEmpty() && refusal != null) {
            publish(
                    created.getFirst(),
                    command,
                    1,
                    "SUBMISSION_REJECTED",
                    "FAILED",
                    null,
                    null,
                    new Evidence("WORKER_ADMISSION", refusal));
            jdbc.update("UPDATE attempt_intent SET sequence = 1 WHERE id = ?", created.getFirst());
            return;
        }
        if (!created.isEmpty()) {
            publish(
                    created.getFirst(),
                    command,
                    1,
                    "COMMAND_ACCEPTED",
                    "SUBMITTING",
                    null,
                    null,
                    new Evidence("WORKER_LEDGER", "COMMAND_PERSISTED"));
            jdbc.update("UPDATE attempt_intent SET sequence = 1 WHERE id = ?", created.getFirst());
            return;
        }
        var previous =
                jdbc.queryForList("""
                SELECT fingerprint FROM attempt_intent WHERE tenant_id = ? AND job_run_id = ? AND attempt_id = ?
                """, String.class, command.tenantId(), command.jobRunId(), command.attemptId());
        if (!previous.equals(List.of(fingerprint))) {
            quarantine(record, "CONFLICTING_ATTEMPT_OR_IDEMPOTENCY_KEY");
        }
    }

    private void stageControl(ConsumerRecord<String, String> record, ExecutionCommand command, String binding) {
        // Serialize a late control against dispatch. Early controls remain durable by immutable route binding.
        var existing = jdbc.query(
                """
                SELECT id, binding, state, native_id, sequence, command_json FROM attempt_intent
                WHERE tenant_id = ? AND job_run_id = ? AND attempt_id = ?
                FOR UPDATE
                """,
                (row, index) -> new ControlTarget(
                        row.getLong("id"),
                        row.getString("binding"),
                        row.getString("state"),
                        row.getString("native_id"),
                        row.getLong("sequence"),
                        row.getString("command_json")),
                command.tenantId(),
                command.jobRunId(),
                command.attemptId());
        if (!existing.isEmpty() && !existing.getFirst().binding().equals(binding)) {
            quarantine(record, "CONTROL_ROUTE_MISMATCH");
            return;
        }
        int inserted =
                jdbc.update("""
                INSERT INTO control_inbox (tenant_id, control_request_id, binding, control_action)
                VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING
                """, command.tenantId(), command.controlRequestId(), binding, command.controlAction());
        if (inserted == 0) {
            boolean same = Boolean.TRUE.equals(jdbc.queryForObject(
                    """
                    SELECT binding = ? AND control_action = ? FROM control_inbox
                    WHERE tenant_id = ? AND control_request_id = ?
                    """,
                    Boolean.class,
                    binding,
                    command.controlAction(),
                    command.tenantId(),
                    command.controlRequestId()));
            if (!same) {
                quarantine(record, "CONFLICTING_CONTROL_ID");
            }
            return;
        }
        if (!existing.isEmpty() && "RECONCILE".equals(command.controlAction())) {
            reconcile(existing.getFirst());
        } else if (!existing.isEmpty()
                && "CANCEL".equals(command.controlAction())
                && !FINAL.contains(existing.getFirst().state())) {
            jdbc.update(
                    "UPDATE attempt_intent SET available_at = now() WHERE id = ?",
                    existing.getFirst().id());
        }
    }

    private record ControlTarget(
            long id, String binding, String state, String nativeId, long sequence, String commandJson) {}

    /**
     * RECONCILE (audit F-02). UNKNOWN becomes RECONCILING: a worker looks the native execution up again and
     * publishes what it really is. An attempt still in flight is just observed sooner. A final attempt answers
     * at once with its final status again (new sequence), so Atlas always gets a reply.
     */
    private void reconcile(ControlTarget target) {
        switch (target.state()) {
            case "UNKNOWN" -> jdbc.update("""
                    UPDATE attempt_intent SET state = 'RECONCILING', available_at = now(), updated_at = now()
                    WHERE id = ?
                    """, target.id());
            case "SUCCEEDED", "FAILED", "TIMED_OUT", "CANCELLED" -> {
                long next = target.sequence() + 1;
                jdbc.update(
                        "UPDATE attempt_intent SET sequence = ?, updated_at = now() WHERE id = ?", next, target.id());
                publish(
                        target.id(),
                        decode(target.commandJson()),
                        next,
                        "CONTROL_OBSERVATION",
                        target.state(),
                        target.nativeId(),
                        null,
                        new Evidence("WORKER_LEDGER", "RECONCILED already final"));
            }
            default -> jdbc.update("UPDATE attempt_intent SET available_at = now() WHERE id = ?", target.id());
        }
    }

    /**
     * Records a rejected record. True only the first time this content is quarantined (a redelivery, or the same
     * bytes sent again, is not new), so a caller answers each distinct rejected command once.
     */
    boolean quarantine(ConsumerRecord<String, String> record, String reason) {
        String digest = ContractJson.digest(java.util.Objects.toString(record.value(), ""));
        boolean seen = Boolean.TRUE.equals(jdbc.queryForObject(
                "SELECT EXISTS (SELECT 1 FROM command_quarantine WHERE fingerprint = ?)", Boolean.class, digest));
        int inserted = jdbc.update("""
                INSERT INTO command_quarantine (topic, partition_id, record_offset, fingerprint, reason)
                VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING
                """, record.topic(), record.partition(), record.offset(), digest, reason);
        return inserted == 1 && !seen;
    }

    /** Whether an attempt with this identity exists (to decide if a contract rejection may be answered). */
    boolean attemptExists(String tenantId, String jobRunId, String attemptId) {
        return Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS (SELECT 1 FROM attempt_intent WHERE tenant_id = ? AND job_run_id = ? AND attempt_id = ?)
                """, Boolean.class, tenantId, jobRunId, attemptId));
    }

    // ------------------------------------------------------------------ claims

    Optional<Attempt> claim() {
        return claim(1).stream().findFirst();
    }

    /**
     * Claims up to {@code limit} attempts that are due, with a lease and a new fence each. PENDING becomes
     * DISPATCHING. A PENDING attempt that was cancelled or is past its submission deadline is answered here and
     * not returned. DISPATCHING (an earlier submit whose outcome is unknown, e.g. the agent crashed) and
     * RECONCILING are returned so the worker can look the native execution up (audit F-01, F-02).
     */
    List<Attempt> claim(int limit) {
        List<Attempt> claimed = transaction.execute(status -> {
            var rows = jdbc.query(
                    """
                    SELECT a.id, a.command_json, a.state, a.native_id, a.sequence, a.binding, now() AS db_now,
                           EXISTS (SELECT 1 FROM control_inbox c
                                   WHERE c.binding = a.binding AND c.control_action = 'CANCEL') AS cancel
                    FROM attempt_intent a
                    WHERE a.available_at <= now() AND (a.lease_until IS NULL OR a.lease_until <= now())
                      AND a.state IN ('PENDING', 'DISPATCHING', 'SUBMITTED', 'RUNNING', 'RECONCILING')
                    ORDER BY a.available_at, a.id LIMIT ? FOR UPDATE OF a SKIP LOCKED
                    """,
                    (row, index) -> new ClaimRow(
                            row.getLong("id"),
                            row.getString("command_json"),
                            row.getString("state"),
                            row.getString("native_id"),
                            row.getLong("sequence"),
                            row.getTimestamp("db_now").toInstant(),
                            row.getBoolean("cancel")),
                    Math.max(1, limit));
            if (rows.isEmpty()) {
                return List.of();
            }
            Map<Long, Long> fences = new LinkedHashMap<>();
            jdbc.query(
                    con -> {
                        var statement = con.prepareStatement("""
                        UPDATE attempt_intent
                        SET state = CASE WHEN state = 'PENDING' THEN 'DISPATCHING' ELSE state END,
                            fence = fence + 1, lease_until = now() + make_interval(secs => ?), updated_at = now()
                        WHERE id = ANY (?) RETURNING id, fence
                        """);
                        statement.setLong(1, leaseSeconds);
                        Array ids = con.createArrayOf(
                                "bigint", rows.stream().map(ClaimRow::id).toArray());
                        statement.setArray(2, ids);
                        return statement;
                    },
                    row -> {
                        fences.put(row.getLong("id"), row.getLong("fence"));
                    });

            List<Attempt> due = new ArrayList<>();
            for (ClaimRow row : rows) {
                ExecutionCommand command = decode(row.command());
                Attempt attempt = new Attempt(
                        row.id(),
                        command,
                        row.state(),
                        row.nativeId(),
                        row.sequence(),
                        fences.get(row.id()),
                        row.cancel(),
                        row.dbNow());
                if ("PENDING".equals(row.state()) && (row.cancel() || attempt.deadlinePassed())) {
                    finish(
                            attempt,
                            row.cancel() ? "CONTROL_OBSERVATION" : "SUBMISSION_REJECTED",
                            row.cancel() ? "CANCELLED" : "FAILED",
                            null,
                            null,
                            new Evidence(
                                    "WORKER_LEDGER", row.cancel() ? "CANCELLED_BEFORE_SUBMIT" : "DEADLINE_EXPIRED"));
                    continue;
                }
                due.add(attempt);
            }
            return due;
        });
        return claimed == null ? List.of() : claimed;
    }

    private record ClaimRow(
            long id, String command, String state, String nativeId, long sequence, Instant dbNow, boolean cancel) {}

    // ------------------------------------------------------------------ outcomes

    void recordSubmission(Attempt attempt, Submission submission, String source) {
        transaction.executeWithoutResult(status -> {
            switch (submission.disposition()) {
                case ACKNOWLEDGED ->
                    finish(
                            attempt,
                            "SUBMISSION_ACKNOWLEDGED",
                            "SUBMITTED",
                            submission.nativeId(),
                            submission.nativeStatus(),
                            new Evidence(source, submission.evidenceRef()));
                case REJECTED ->
                    finish(
                            attempt,
                            "SUBMISSION_REJECTED",
                            "FAILED",
                            null,
                            null,
                            new Evidence(source, submission.evidenceRef()));
                case UNCERTAIN ->
                    finish(attempt, "UNCERTAIN", "UNKNOWN", null, null, new Evidence(source, submission.evidenceRef()));
            }
        });
    }

    void recordObservation(Attempt attempt, Result result, String source) {
        // Nothing new natively (still queued, or the same status as last published): no event, look again later.
        if (result.status() == NativeObservationAdapter.Status.NO_CHANGE
                || result.status().name().equals(attempt.state())) {
            retryLater(attempt);
            return;
        }
        String kind = switch (result.status()) {
            case RUNNING -> "NATIVE_PROGRESS";
            case UNKNOWN -> "UNCERTAIN";
            default -> "NATIVE_TERMINAL";
        };
        record(
                attempt,
                kind,
                result.status().name(),
                attempt.nativeId(),
                result.nativeStatus(),
                new Evidence(source, result.evidenceRef()));
    }

    /** Publishes one fact and moves the attempt to {@code state}, if this worker still holds the claim. */
    void record(Attempt attempt, String kind, String state, String nativeId, String nativeStatus, Evidence evidence) {
        transaction.executeWithoutResult(status -> finish(attempt, kind, state, nativeId, nativeStatus, evidence));
    }

    /** Releases the claim without a fact; the attempt (in the same state) is due again after the poll interval. */
    void retryLater(Attempt attempt) {
        jdbc.update("""
                UPDATE attempt_intent SET lease_until = NULL, available_at = now() + make_interval(secs => ?)
                WHERE id = ? AND fence = ? AND lease_until > now()
                """, pollSeconds, attempt.id(), attempt.fence());
    }

    private void finish(
            Attempt attempt, String kind, String state, String nativeId, String nativeStatus, Evidence evidence) {
        long next = attempt.sequence() + 1;
        int updated = jdbc.update("""
                UPDATE attempt_intent SET state = ?, native_id = ?, sequence = ?, lease_until = NULL,
                    available_at = now() + interval '1 second', updated_at = now()
                WHERE id = ? AND fence = ? AND lease_until > now()
                """, state, nativeId, next, attempt.id(), attempt.fence());
        if (updated == 1) {
            publish(attempt.id(), attempt.command(), next, kind, state, nativeId, nativeStatus, evidence);
        }
    }

    private void publish(
            long attemptId,
            ExecutionCommand command,
            long sequence,
            String kind,
            String state,
            String nativeId,
            String nativeStatus,
            Evidence evidence) {
        var observation = ExecutionObservation.from(
                command, Instant.now(), sequence, kind, state, nativeId, nativeStatus, evidence);
        jdbc.update(
                """
                INSERT INTO observation_outbox (attempt_id, sequence, event_id, partition_key, topic, payload)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                attemptId,
                sequence,
                observation.eventId(),
                command.key(),
                observationTopic,
                serialize(observation));
    }

    // ------------------------------------------------------------------ relay

    Optional<Outbound> claimOutbound() {
        return claimOutbound(1).stream().findFirst();
    }

    /**
     * Up to {@code limit} unpublished facts, at most one per attempt: only a fact whose earlier facts are all
     * published qualifies, so each attempt's facts still leave strictly in sequence order.
     */
    List<Outbound> claimOutbound(int limit) {
        return jdbc.query(
                """
                WITH next AS (
                    SELECT open.id FROM observation_outbox open
                    WHERE open.published_at IS NULL AND (open.lease_until IS NULL OR open.lease_until <= now())
                      AND NOT EXISTS (
                        SELECT 1 FROM observation_outbox earlier
                        WHERE earlier.attempt_id = open.attempt_id AND earlier.sequence < open.sequence
                          AND earlier.published_at IS NULL)
                    ORDER BY open.id LIMIT ? FOR UPDATE SKIP LOCKED
                )
                UPDATE observation_outbox outbox SET fence = fence + 1, lease_until = now() + interval '30 seconds'
                FROM next WHERE outbox.id = next.id
                RETURNING outbox.id, fence, topic, partition_key, payload
                """,
                (row, index) -> new Outbound(
                        row.getLong("id"),
                        row.getLong("fence"),
                        row.getString("topic"),
                        row.getString("partition_key"),
                        row.getString("payload")),
                Math.max(1, limit));
    }

    void markPublished(Outbound message) {
        jdbc.update("""
                UPDATE observation_outbox SET published_at = now(), lease_until = NULL
                WHERE id = ? AND fence = ?
                """, message.id(), message.fence());
    }

    void markPublished(List<Outbound> messages) {
        if (messages.isEmpty()) {
            return;
        }
        jdbc.batchUpdate("""
                UPDATE observation_outbox SET published_at = now(), lease_until = NULL
                WHERE id = ? AND fence = ?
                """, messages, messages.size(), (statement, message) -> {
            statement.setLong(1, message.id());
            statement.setLong(2, message.fence());
        });
    }

    // ------------------------------------------------------------------ retention (audit F-06)

    /**
     * Deletes what is older than {@code days}: final attempts whose facts are all published (with those facts),
     * inbox and control rows, and quarantine records. Safe because a redelivered old command is past its
     * submission deadline and can only be answered DEADLINE_EXPIRED, never run. Deletes in bounded batches.
     */
    Map<String, Integer> purge(int days, int batch) {
        Map<String, Integer> deleted = new LinkedHashMap<>();
        deleted.put(
                "attempts",
                loop(() -> transaction.execute(status -> {
                    var ids = jdbc.queryForList("""
                    SELECT a.id FROM attempt_intent a
                    WHERE a.state IN ('SUCCEEDED', 'FAILED', 'TIMED_OUT', 'CANCELLED', 'UNKNOWN')
                      AND a.updated_at < now() - make_interval(days => ?)
                      AND NOT EXISTS (SELECT 1 FROM observation_outbox o
                                      WHERE o.attempt_id = a.id AND o.published_at IS NULL)
                    LIMIT ? FOR UPDATE SKIP LOCKED
                    """, Long.class, days, batch);
                    if (ids.isEmpty()) {
                        return 0;
                    }
                    Long[] array = ids.toArray(Long[]::new);
                    jdbc.update(con -> {
                        var statement =
                                con.prepareStatement("DELETE FROM observation_outbox WHERE attempt_id = ANY (?)");
                        statement.setArray(1, con.createArrayOf("bigint", array));
                        return statement;
                    });
                    return jdbc.update(con -> {
                        var statement = con.prepareStatement("DELETE FROM attempt_intent WHERE id = ANY (?)");
                        statement.setArray(1, con.createArrayOf("bigint", array));
                        return statement;
                    });
                })));
        deleted.put("commands", loop(() -> jdbc.update("""
                DELETE FROM command_inbox WHERE ctid IN (SELECT ctid FROM command_inbox
                WHERE received_at < now() - make_interval(days => ?) LIMIT ?)
                """, days, batch)));
        deleted.put("controls", loop(() -> jdbc.update("""
                DELETE FROM control_inbox WHERE ctid IN (SELECT ctid FROM control_inbox
                WHERE received_at < now() - make_interval(days => ?) LIMIT ?)
                """, days, batch)));
        deleted.put("quarantine", loop(() -> jdbc.update("""
                DELETE FROM command_quarantine WHERE ctid IN (SELECT ctid FROM command_quarantine
                WHERE recorded_at < now() - make_interval(days => ?) LIMIT ?)
                """, days, batch)));
        return deleted;
    }

    private static int loop(java.util.function.Supplier<Integer> batch) {
        int total = 0;
        for (int round = 0; round < 1_000; round++) {
            Integer count = batch.get();
            if (count == null || count == 0) {
                break;
            }
            total += count;
        }
        return total;
    }

    // ------------------------------------------------------------------ helpers

    private ExecutionCommand decode(String payload) {
        try {
            return mapper.readValue(payload, ExecutionCommand.class);
        } catch (JsonProcessingException error) {
            throw new IllegalStateException("Cannot decode durable command", error);
        }
    }

    private String serialize(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (JsonProcessingException error) {
            throw new IllegalStateException("Cannot encode durable connector event", error);
        }
    }
}
