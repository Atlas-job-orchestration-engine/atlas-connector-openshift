package io.atlas.platform.contracts;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.List;
import java.util.regex.Pattern;

public record ExecutionCommand(
        int schemaVersion, String eventId, String eventType, Instant occurredAt,
        String tenantId, String applicationId, String workflowRunId, String nodeId,
        String jobRunId, String attemptId, Integer attemptNumber, String connectorType, String jobType,
        String targetRef, int targetVersion, Integer jobDefinitionVersion, String idempotencyKey,
        String correlationId, String causationId, String effectivePriority, JsonNode parameters,
        Instant submissionDeadlineAt, Route route, String controlAction, String controlRequestId
) {
    public static final String REQUEST = "EXECUTION_REQUESTED";
    public static final String CONTROL = "EXECUTION_CONTROL_REQUESTED";
    private static final Pattern KEY_PART = Pattern.compile("[a-zA-Z0-9_.-]{1,128}");

    public record Route(String workerId, int routeVersion) {}

    public void validate(WorkerRoute expected, String key) {
        if (schemaVersion != 1 || occurredAt == null || targetVersion < 1 || !expected.connectorType().equals(connectorType)
                || !expected.jobType().equals(jobType) || route == null
                || !expected.workerId().equals(route.workerId()) || expected.routeVersion() != route.routeVersion()) {
            throw new IllegalArgumentException("UNSUPPORTED_CONTRACT_OR_ROUTE");
        }
        if (!validKeyPart(tenantId) || !validKeyPart(jobRunId) || !validKeyPart(attemptId)
                || !key().equals(key)) {
            throw new IllegalArgumentException("INVALID_PARTITION_KEY");
        }
        require(eventId, applicationId, workflowRunId, nodeId, targetRef, correlationId);
        if (REQUEST.equals(eventType)) {
            require(idempotencyKey, effectivePriority);
            if (attemptNumber == null || attemptNumber < 1 || jobDefinitionVersion == null
                    || jobDefinitionVersion < 1 || submissionDeadlineAt == null
                    || parameters == null || !parameters.isObject()) {
                throw new IllegalArgumentException("INVALID_EXECUTION_REQUEST");
            }
        } else if (CONTROL.equals(eventType)) {
            require(controlRequestId);
            if (!"CANCEL".equals(controlAction) && !"RECONCILE".equals(controlAction)) {
                throw new IllegalArgumentException("UNSUPPORTED_CONTROL");
            }
        } else {
            throw new IllegalArgumentException("UNSUPPORTED_EVENT_TYPE");
        }
    }

    public String key() {
        return tenantId + ":" + jobRunId;
    }

    public boolean requestsExecution() {
        return REQUEST.equals(eventType);
    }

    public List<Object> attemptBinding() {
        return List.of(tenantId, applicationId, workflowRunId, nodeId, jobRunId, attemptId,
                connectorType, jobType, targetRef, targetVersion, route.workerId(), route.routeVersion());
    }

    private static boolean validKeyPart(String part) {
        return part != null && KEY_PART.matcher(part).matches();
    }

    private static void require(String... values) {
        for (String value : values) {
            if (value == null || value.isBlank() || value.length() > 512) {
                throw new IllegalArgumentException("INVALID_REQUIRED_FIELD");
            }
        }
    }
}
