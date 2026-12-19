package io.atlas.platform.runtime;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.CommandAdmission;
import io.atlas.platform.contracts.CommandRejectedException;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.WorkerRoute;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import java.util.regex.Pattern;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;

final class CommandListener {
    private static final Logger LOG = LoggerFactory.getLogger(CommandListener.class);
    private static final int MAX_BYTES = 32 * 1024;
    private static final Pattern KEY_PART = Pattern.compile("[a-zA-Z0-9_.-]{1,128}");
    private final ObjectMapper mapper = ContractJson.mapper();
    private final WorkerLedger ledger;
    private final WorkerRoute route;
    private final CommandAdmission admission;
    private final CommandSignature signature;
    private final KafkaTemplate<String, String> kafka;
    private final String observationTopic;
    private final String targetRef;

    CommandListener(
            WorkerLedger ledger,
            WorkerRoute route,
            CommandAdmission admission,
            @Value("${atlas.simulator-enabled:false}") boolean simulatorEnabled,
            @Value("${atlas.worker.command-signing-keys:}") String signingKeys,
            KafkaTemplate<String, String> kafka,
            @Value("${atlas.worker.observation-topic}") String observationTopic,
            @Value("${atlas.worker.target-ref:}") String targetRef) {
        if (admission.simulatorOnly() && !simulatorEnabled) {
            throw new IllegalStateException("This worker assembly requires explicit simulator mode");
        }
        this.ledger = ledger;
        this.route = route;
        this.admission = admission;
        this.signature = CommandSignature.parse(signingKeys);
        this.kafka = kafka;
        this.observationTopic = observationTopic;
        this.targetRef = targetRef;
        if (signature.enabled()) {
            LOG.info("Command signatures required (header {}), keys: {}", CommandSignature.HEADER, signature.keyIds());
        }
    }

    @KafkaListener(topics = "${atlas.worker.command-topic}")
    void receive(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        JsonNode raw = null;
        try {
            String payload = record.value();
            if (payload == null || payload.getBytes(StandardCharsets.UTF_8).length > MAX_BYTES) {
                throw new IllegalArgumentException("COMMAND_SIZE_OR_EMPTY");
            }
            String unsigned = signature.verify(record); // audit F-14: authenticity beyond Kafka ACLs (opt-in)
            if (unsigned != null) {
                ledger.quarantine(record, unsigned); // never answered: the sender is not authenticated
                acknowledgment.acknowledge();
                return;
            }
            raw = mapper.readTree(payload);
            if (raw == null || !raw.isObject() || !timestampsAreText(raw)) {
                throw new IllegalArgumentException("INVALID_ENVELOPE");
            }
            ExecutionCommand command = mapper.treeToValue(raw, ExecutionCommand.class);
            command.validate(route, record.key());
            String refusal = null;
            try {
                admission.admit(command);
            } catch (CommandRejectedException rejected) {
                refusal = rejected.getMessage(); // identity is valid: answer Atlas instead of going silent
            }
            if (refusal != null && !command.requestsExecution()) {
                throw new IllegalArgumentException(refusal);
            }
            ledger.stage(record, raw, command, refusal);
        } catch (JsonProcessingException error) {
            ledger.quarantine(record, "MALFORMED_JSON");
        } catch (IllegalArgumentException error) {
            if (ledger.quarantine(record, error.getMessage())) {
                answer(record, raw, error.getMessage());
            }
        } catch (DataIntegrityViolationException error) {
            // audit F-20: a record the ledger can never store must not halt the partition forever.
            ledger.quarantine(record, "LEDGER_REJECTED");
            LOG.warn(
                    "Command at {}-{}@{} rejected by the ledger: {}",
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    error.getMostSpecificCause().getMessage());
        }
        acknowledgment.acknowledge();
    }

    /**
     * Audit F-05: a run command that fails the contract but carries a valid identity (tenant, run, attempt,
     * matching key) and no recorded attempt gets one FAILED fact, so Atlas or the UI is not left waiting.
     * Best effort (not through the outbox), sent only once per record: the quarantine row stays for operators.
     */
    private void answer(ConsumerRecord<String, String> record, JsonNode raw, String reason) {
        if (raw == null
                || !raw.isObject()
                || !ExecutionCommand.REQUEST.equals(raw.path("eventType").asText())) {
            return;
        }
        String tenant = raw.path("tenantId").asText("");
        String run = raw.path("jobRunId").asText("");
        String attempt = raw.path("attemptId").asText("");
        if (!KEY_PART.matcher(tenant).matches()
                || !KEY_PART.matcher(run).matches()
                || !KEY_PART.matcher(attempt).matches()
                || !(tenant + ":" + run).equals(record.key())) {
            return;
        }
        try {
            if (ledger.attemptExists(tenant, run, attempt)) {
                return;
            }
            Instant now = Instant.now();
            ObjectNode fact = mapper.createObjectNode();
            fact.put("schemaVersion", 1);
            fact.put("eventId", UUID.randomUUID().toString());
            fact.put("eventType", "EXECUTION_OBSERVED");
            fact.put("occurredAt", now.toString());
            fact.put("tenantId", tenant);
            fact.put("applicationId", text(raw, "applicationId", "unknown"));
            fact.put("workflowRunId", text(raw, "workflowRunId", "unknown"));
            fact.put("nodeId", text(raw, "nodeId", "unknown"));
            fact.put("jobRunId", run);
            fact.put("attemptId", attempt);
            fact.put("connectorType", route.connectorType());
            fact.put("targetRef", text(raw, "targetRef", targetRef.isBlank() ? "unknown" : targetRef));
            fact.put("targetVersion", Math.max(1, raw.path("targetVersion").asInt(1)));
            fact.put("workerId", route.workerId());
            fact.put("routeVersion", route.routeVersion());
            fact.put("correlationId", text(raw, "correlationId", text(raw, "eventId", "unknown")));
            if (raw.path("eventId").isTextual()) {
                fact.put("causationId", raw.path("eventId").asText());
            }
            fact.put("observationKind", "SUBMISSION_REJECTED");
            fact.put("executionStatus", "FAILED");
            fact.putNull("nativeExecutionId");
            fact.putNull("nativeStatus");
            fact.put("observedAt", now.toString());
            fact.put("observationSequence", 1);
            fact.putObject("evidence").put("source", "WORKER_CONTRACT").put("reference", reason);
            kafka.send(observationTopic, record.key(), mapper.writeValueAsString(fact));
        } catch (Exception error) {
            LOG.warn("Contract rejection not answered ({})", error.getClass().getSimpleName());
        }
    }

    private static String text(JsonNode raw, String field, String fallback) {
        String value = raw.path(field).asText("");
        return value.isBlank() || value.length() > 512 ? fallback : value;
    }

    private boolean timestampsAreText(JsonNode raw) {
        return raw.path("occurredAt").isTextual()
                && (!ExecutionCommand.REQUEST.equals(raw.path("eventType").asText())
                        || raw.path("submissionDeadlineAt").isTextual());
    }
}
