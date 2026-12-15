package io.atlas.platform.containerjobs;

import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionCommand;

/**
 * Deterministic native names for one attempt. Derived from tenant + job run + attempt, so a second
 * create for the same attempt collides with the first (Kubernetes 409, Docker name conflict) instead
 * of running twice. The same name on every platform makes an attempt easy to find by hand.
 */
public final class AttemptNaming {
    /** Label/annotation keys shared by every container connector. */
    public static final String ATTEMPT_HASH = "atlas.io/attempt-hash";
    public static final String DEFINITION = "atlas.io/definition";
    public static final String TENANT = "atlas.io/tenant-id";
    public static final String JOB_RUN = "atlas.io/job-run-id";
    public static final String ATTEMPT = "atlas.io/attempt-id";
    public static final String IDEMPOTENCY = "atlas.io/idempotency-key";
    public static final String TARGET = "atlas.io/target";
    public static final String NETWORK = "atlas.io/network";

    private AttemptNaming() {}

    public static String attemptHash(ExecutionCommand command) {
        return ContractJson.digest(command.tenantId() + ":" + command.jobRunId() + ":" + command.attemptId())
                .substring(0, 24);
    }

    /** {@code atlas-<24 hex>}: valid as a Kubernetes Job name and a Docker container name. */
    public static String name(ExecutionCommand command) {
        return "atlas-" + attemptHash(command);
    }
}
