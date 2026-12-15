package io.atlas.platform.testkit;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionObservation;
import io.atlas.platform.contracts.WorkerRoute;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

public final class MockAtlas implements AutoCloseable {

    private final ObjectMapper mapper = ContractJson.mapper();
    private final KafkaProducer<String, String> commands;
    private final KafkaConsumer<String, String> observations;
    private final List<String> heartbeats = new java.util.concurrent.CopyOnWriteArrayList<>();

    /** Raw CONNECTOR_HEARTBEAT messages seen by {@link #poll(Duration)} so far. */
    public List<String> heartbeats() {
        return List.copyOf(heartbeats);
    }

    public MockAtlas(String bootstrapServers, List<WorkerRoute> routes) {
        var properties = new Properties();
        properties.put("bootstrap.servers", bootstrapServers);
        properties.put("max.block.ms", "15000");
        properties.put("delivery.timeout.ms", "15000");
        properties.put("request.timeout.ms", "10000");
        commands = new KafkaProducer<>(properties, new StringSerializer(), new StringSerializer());
        var consumerProperties = new Properties();
        consumerProperties.put("bootstrap.servers", bootstrapServers);
        consumerProperties.put("auto.offset.reset", "earliest");
        consumerProperties.put("enable.auto.commit", "false");
        consumerProperties.put("group.id", "atlas-smoke-" + UUID.randomUUID());
        observations = new KafkaConsumer<>(consumerProperties, new StringDeserializer(), new StringDeserializer());
        observations.subscribe(routes.stream().map(WorkerRoute::observationTopic).toList());
    }

    public ObjectNode command(WorkerRoute route, String scenario) {
        var parameters = mapper.createObjectNode().put("scenario", scenario);
        return command(route, "simulator", parameters);
    }

    /** An EXECUTION_REQUESTED for a real target registered on the worker, with job-type parameters. */
    public ObjectNode command(WorkerRoute route, String targetRef, ObjectNode parameters) {
        String job = UUID.randomUUID().toString();
        String attempt = UUID.randomUUID().toString();
        var command = mapper.createObjectNode();
        command.put("schemaVersion", 1).put("eventType", "EXECUTION_REQUESTED")
                .put("eventId", UUID.randomUUID().toString()).put("occurredAt", Instant.now().toString())
                .put("tenantId", "local").put("applicationId", "mock-atlas").put("workflowRunId", "smoke")
                .put("nodeId", route.workerId()).put("jobRunId", job).put("attemptId", attempt)
                .put("attemptNumber", 1).put("connectorType", route.connectorType()).put("jobType", route.jobType())
                .put("targetRef", targetRef).put("targetVersion", 1).put("jobDefinitionVersion", 1)
                .put("idempotencyKey", "local:" + job + ":1").put("correlationId", job)
                .put("effectivePriority", "STANDARD").put("submissionDeadlineAt", Instant.now().plusSeconds(300).toString());
        command.set("parameters", parameters.deepCopy());
        command.putObject("route").put("workerId", route.workerId()).put("routeVersion", route.routeVersion());
        return command;
    }

    public ObjectNode cancel(ObjectNode request) {
        ObjectNode control = request.deepCopy();
        control.remove(List.of("attemptNumber", "jobDefinitionVersion", "idempotencyKey", "effectivePriority",
                "parameters", "submissionDeadlineAt"));
        return control.put("eventType", "EXECUTION_CONTROL_REQUESTED").put("eventId", UUID.randomUUID().toString())
                .put("controlAction", "CANCEL").put("controlRequestId", UUID.randomUUID().toString());
    }

    public void send(WorkerRoute route, ObjectNode command) throws Exception {
        String key = command.path("tenantId").asText() + ":" + command.path("jobRunId").asText();
        commands.send(new ProducerRecord<>(route.commandTopic(), key, mapper.writeValueAsString(command)))
                .get(20, TimeUnit.SECONDS);
    }

    public record Received(String topic, String key, ExecutionObservation observation) {}

    /** Execution observations only; other worker messages (heartbeats) are kept for {@link #heartbeats()}. */
    public List<Received> poll(Duration timeout) {
        var records = new java.util.ArrayList<Received>();
        for (var record : observations.poll(timeout)) {
            if (record.value() != null && record.value().contains("\"eventType\":\"CONNECTOR_HEARTBEAT\"")) {
                heartbeats.add(record.value());
                continue;
            }
            try {
                records.add(new Received(record.topic(), record.key(),
                        mapper.readValue(record.value(), ExecutionObservation.class)));
            } catch (JsonProcessingException error) {
                throw new IllegalStateException("Malformed observation on " + record.topic(), error);
            }
        }
        return List.copyOf(records);
    }

    @Override
    public void close() {
        try {
            observations.close(Duration.ofSeconds(5));
        } finally {
            commands.close(Duration.ofSeconds(5));
        }
    }
}
