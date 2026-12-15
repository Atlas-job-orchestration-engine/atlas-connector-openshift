package io.atlas.platform.contracts;

import java.time.Instant;
import java.util.UUID;

public record ExecutionObservation(
        int schemaVersion, String eventId, String eventType, Instant occurredAt,
        String tenantId, String applicationId, String workflowRunId, String nodeId,
        String jobRunId, String attemptId, String connectorType, String targetRef, int targetVersion,
        String workerId, int routeVersion, String correlationId, String causationId,
        String observationKind, String executionStatus, String nativeExecutionId, String nativeStatus,
        Instant observedAt, long observationSequence, Evidence evidence
) {
    public record Evidence(String source, String reference) {}

    public static ExecutionObservation from(ExecutionCommand command, Instant now, long sequence,
            String kind, String status, String nativeId, String nativeStatus, Evidence evidence) {
        return new ExecutionObservation(1, UUID.randomUUID().toString(), "EXECUTION_OBSERVED", now,
                command.tenantId(), command.applicationId(), command.workflowRunId(), command.nodeId(),
                command.jobRunId(), command.attemptId(), command.connectorType(), command.targetRef(),
                command.targetVersion(), command.route().workerId(), command.route().routeVersion(),
                command.correlationId(), command.eventId(), kind, status, nativeId, nativeStatus,
                now, sequence, evidence);
    }
}
