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
import java.time.Instant;
import java.util.Optional;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

final class WorkerLedger {
    private final ObjectMapper mapper = ContractJson.mapper();
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;
    private final String observationTopic;
    private final long pollSeconds;

    record Attempt(long id, ExecutionCommand command, String state, String nativeId, long sequence,
                   long fence, boolean cancelRequested) {}

    record Outbound(long id, long fence, String topic, String key, String payload) {}

    WorkerLedger(JdbcTemplate jdbc, TransactionTemplate transaction,
            @Value("${atlas.worker.observation-topic}") String observationTopic,
            @Value("${atlas.worker.poll-interval-seconds:2}") long pollSeconds) {
        this.jdbc = jdbc;
        this.transaction = transaction;
        this.observationTopic = observationTopic;
        this.pollSeconds = Math.max(1, pollSeconds);
    }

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

    private void stageAttempt(ConsumerRecord<String, String> record, JsonNode raw, ExecutionCommand command,
            String binding, String refusal) {
        ObjectNode equivalent = raw.deepCopy();
        equivalent.remove(java.util.List.of("eventId", "occurredAt", "correlationId", "causationId"));
        String fingerprint = ContractJson.fingerprint(mapper, equivalent);
        var created = jdbc.query("""
                INSERT INTO attempt_intent (tenant_id, job_run_id, attempt_id, idempotency_key,
                                            fingerprint, binding, command_json, state)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING RETURNING id
                """, (row, index) -> row.getLong(1), command.tenantId(), command.jobRunId(),
                command.attemptId(), command.idempotencyKey(), fingerprint, binding, serialize(command),
                refusal == null ? "PENDING" : "FAILED");
        if (!created.isEmpty() && refusal != null) {
            publish(created.getFirst(), command, 1, "SUBMISSION_REJECTED", "FAILED", null, null,
                    new Evidence("WORKER_ADMISSION", refusal));
            jdbc.update("UPDATE attempt_intent SET sequence = 1 WHERE id = ?", created.getFirst());
            return;
        }
        if (!created.isEmpty()) {
            publish(created.getFirst(), command, 1, "COMMAND_ACCEPTED", "SUBMITTING", null, null,
                    new Evidence("WORKER_LEDGER", "COMMAND_PERSISTED"));
            jdbc.update("UPDATE attempt_intent SET sequence = 1 WHERE id = ?", created.getFirst());
            return;
        }
        var previous = jdbc.queryForList("""
                SELECT fingerprint FROM attempt_intent WHERE tenant_id = ? AND job_run_id = ? AND attempt_id = ?
                """, String.class, command.tenantId(), command.jobRunId(), command.attemptId());
        if (!previous.equals(java.util.List.of(fingerprint))) {
            quarantine(record, "CONFLICTING_ATTEMPT_OR_IDEMPOTENCY_KEY");
        }
    }

    private void stageControl(ConsumerRecord<String, String> record, ExecutionCommand command, String binding) {
        // Serialize a late cancel against dispatch. Early controls remain durable by immutable route binding.
        var existing = jdbc.queryForList("""
                SELECT binding FROM attempt_intent WHERE tenant_id = ? AND job_run_id = ? AND attempt_id = ?
                FOR UPDATE
                """, String.class, command.tenantId(), command.jobRunId(), command.attemptId());
        if (!existing.isEmpty() && !existing.getFirst().equals(binding)) {
            quarantine(record, "CONTROL_ROUTE_MISMATCH");
            return;
        }
        int inserted = jdbc.update("""
                INSERT INTO control_inbox (tenant_id, control_request_id, binding, control_action)
                VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING
                """, command.tenantId(), command.controlRequestId(), binding, command.controlAction());
        if (inserted == 0) {
            boolean same = Boolean.TRUE.equals(jdbc.queryForObject("""
                    SELECT binding = ? AND control_action = ? FROM control_inbox
                    WHERE tenant_id = ? AND control_request_id = ?
                    """, Boolean.class, binding, command.controlAction(), command.tenantId(), command.controlRequestId()));
            if (!same) {
                quarantine(record, "CONFLICTING_CONTROL_ID");
            }
        }
    }

    void quarantine(ConsumerRecord<String, String> record, String reason) {
        jdbc.update("""
                INSERT INTO command_quarantine (topic, partition_id, record_offset, fingerprint, reason)
                VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING
                """, record.topic(), record.partition(), record.offset(),
                ContractJson.digest(java.util.Objects.toString(record.value(), "")), reason);
    }

    Optional<Attempt> claim() {
        return transaction.execute(status -> {
            var rows = jdbc.query("""
                    SELECT id, command_json, state, native_id, sequence, fence, binding
                    FROM attempt_intent
                    WHERE available_at <= now() AND (lease_until IS NULL OR lease_until <= now())
                      AND state IN ('PENDING', 'DISPATCHING', 'SUBMITTED', 'RUNNING')
                    ORDER BY available_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
                    """, (row, index) -> new ClaimRow(row.getLong("id"), row.getString("command_json"),
                            row.getString("state"), row.getString("native_id"), row.getLong("sequence"),
                            row.getLong("fence"), row.getString("binding")));
            if (rows.isEmpty()) {
                return Optional.empty();
            }

            ClaimRow row = rows.getFirst();
            boolean cancel = Boolean.TRUE.equals(jdbc.queryForObject("""
                    SELECT EXISTS (SELECT 1 FROM control_inbox WHERE binding = ? AND control_action = 'CANCEL')
                    """, Boolean.class, row.binding()));
            ExecutionCommand command = decode(row.command());
            Attempt attempt = new Attempt(row.id(), command, row.state(), row.nativeId(),
                    row.sequence(), row.fence() + 1, cancel);

            jdbc.update("""
                    UPDATE attempt_intent SET state = ?, fence = ?, lease_until = now() + interval '30 seconds'
                    WHERE id = ?
                    """, "PENDING".equals(row.state()) ? "DISPATCHING" : row.state(), attempt.fence(), attempt.id());

            if ("DISPATCHING".equals(row.state())) {
                finish(attempt, "UNCERTAIN", "UNKNOWN", null, null,
                        new Evidence("WORKER_LEDGER", "SUBMISSION_LEASE_EXPIRED"));
                return Optional.empty();
            }
            if ("PENDING".equals(row.state()) && (cancel || !Instant.now().isBefore(command.submissionDeadlineAt()))) {
                finish(attempt, cancel ? "CONTROL_OBSERVATION" : "SUBMISSION_REJECTED",
                        cancel ? "CANCELLED" : "FAILED", null, null,
                        new Evidence("WORKER_LEDGER", cancel ? "CANCELLED_BEFORE_SUBMIT" : "DEADLINE_EXPIRED"));
                return Optional.empty();
            }
            return Optional.of(attempt);
        });
    }

    private record ClaimRow(long id, String command, String state, String nativeId, long sequence,
                            long fence, String binding) {}

    void recordSubmission(Attempt attempt, Submission submission, String source) {
        transaction.executeWithoutResult(status -> {
            switch (submission.disposition()) {
                case ACKNOWLEDGED -> finish(attempt, "SUBMISSION_ACKNOWLEDGED", "SUBMITTED",
                        submission.nativeId(), submission.nativeStatus(), new Evidence(source, submission.evidenceRef()));
                case REJECTED -> finish(attempt, "SUBMISSION_REJECTED", "FAILED", null, null,
                        new Evidence(source, submission.evidenceRef()));
                case UNCERTAIN -> finish(attempt, "UNCERTAIN", "UNKNOWN", null, null,
                        new Evidence(source, submission.evidenceRef()));
            }
        });
    }

    void recordObservation(Attempt attempt, Result result, String source) {
        // Nothing new natively (still queued, or the same status as last published): no event, look again later.
        if (result.status() == NativeObservationAdapter.Status.NO_CHANGE || result.status().name().equals(attempt.state())) {
            transaction.executeWithoutResult(status -> jdbc.update("""
                    UPDATE attempt_intent SET lease_until = NULL, available_at = now() + make_interval(secs => ?)
                    WHERE id = ? AND fence = ? AND lease_until > now()
                    """, pollSeconds, attempt.id(), attempt.fence()));
            return;
        }
        String kind = switch (result.status()) {
            case RUNNING -> "NATIVE_PROGRESS";
            case UNKNOWN -> "UNCERTAIN";
            default -> "NATIVE_TERMINAL";
        };
        transaction.executeWithoutResult(status -> finish(attempt, kind, result.status().name(),
                attempt.nativeId(), result.nativeStatus(), new Evidence(source, result.evidenceRef())));
    }

    private void finish(Attempt attempt, String kind, String state, String nativeId, String nativeStatus,
            Evidence evidence) {
        long next = attempt.sequence() + 1;
        int updated = jdbc.update("""
                UPDATE attempt_intent SET state = ?, native_id = ?, sequence = ?, lease_until = NULL,
                    available_at = now() + interval '1 second'
                WHERE id = ? AND fence = ? AND lease_until > now()
                """, state, nativeId, next, attempt.id(), attempt.fence());
        if (updated == 1) {
            publish(attempt.id(), attempt.command(), next, kind, state, nativeId, nativeStatus, evidence);
        }
    }

    private void publish(long attemptId, ExecutionCommand command, long sequence, String kind, String state,
            String nativeId, String nativeStatus, Evidence evidence) {
        var observation = ExecutionObservation.from(command, Instant.now(), sequence, kind, state,
                nativeId, nativeStatus, evidence);
        jdbc.update("""
                INSERT INTO observation_outbox (attempt_id, sequence, event_id, partition_key, topic, payload)
                VALUES (?, ?, ?, ?, ?, ?)
                """, attemptId, sequence, observation.eventId(), command.key(), observationTopic, serialize(observation));
    }

    Optional<Outbound> claimOutbound() {
        return jdbc.query("""
                WITH next AS (
                    SELECT open.id FROM observation_outbox open
                    WHERE open.published_at IS NULL AND (open.lease_until IS NULL OR open.lease_until <= now())
                      AND NOT EXISTS (
                        SELECT 1 FROM observation_outbox earlier
                        WHERE earlier.attempt_id = open.attempt_id AND earlier.sequence < open.sequence
                          AND earlier.published_at IS NULL)
                    ORDER BY open.id LIMIT 1 FOR UPDATE SKIP LOCKED
                )
                UPDATE observation_outbox outbox SET fence = fence + 1, lease_until = now() + interval '30 seconds'
                FROM next WHERE outbox.id = next.id
                RETURNING outbox.id, fence, topic, partition_key, payload
                """, (row, index) -> new Outbound(row.getLong("id"), row.getLong("fence"), row.getString("topic"),
                row.getString("partition_key"), row.getString("payload"))).stream().findFirst();
    }

    void markPublished(Outbound message) {
        jdbc.update("""
                UPDATE observation_outbox SET published_at = now(), lease_until = NULL
                WHERE id = ? AND fence = ?
                """, message.id(), message.fence());
    }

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
