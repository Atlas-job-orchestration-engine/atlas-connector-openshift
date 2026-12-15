package io.atlas.platform.contracts;

import java.time.Instant;
import java.util.Map;

/**
 * Agent profile: "who am I, am I healthy, what am I doing", published on the worker's own
 * observation topic beside EXECUTION_OBSERVED (eventType CONNECTOR_HEARTBEAT). Liveness only:
 * it is never evidence about an execution. Atlas marks the worker OFFLINE after missed beats.
 */
public record ConnectorHeartbeat(
        int schemaVersion, String eventId, String eventType, Instant occurredAt,
        String connectorType, String workerId, String jobType, int routeVersion, String targetRef,
        String workerVersion, String instanceId, Instant startedAt, long beat,
        String health, String healthDetail, Map<String, Long> attemptsByState, long outboxBacklog,
        long quarantined
) {
    public static final String TYPE = "CONNECTOR_HEARTBEAT";
}
