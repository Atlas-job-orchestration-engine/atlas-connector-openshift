package io.atlas.openshift.adapter;

import io.atlas.platform.containerjobs.AttemptNaming;
import io.atlas.platform.contracts.ExecutionCommand;

/**
 * Deterministic native identity. The Job name is derived from tenant + job run + attempt, so a
 * second create for the same attempt is rejected by the API server (409) instead of running twice.
 */
public final class OpenShiftNaming {
    public static final String MANAGED_BY = "app.kubernetes.io/managed-by";
    public static final String AGENT = "atlas-openshift-agent";
    public static final String ATTEMPT_HASH = AttemptNaming.ATTEMPT_HASH;
    public static final String DEFINITION = AttemptNaming.DEFINITION;
    public static final String TENANT = AttemptNaming.TENANT;
    public static final String JOB_RUN = AttemptNaming.JOB_RUN;
    public static final String ATTEMPT = AttemptNaming.ATTEMPT;
    public static final String IDEMPOTENCY = AttemptNaming.IDEMPOTENCY;
    public static final String TARGET = AttemptNaming.TARGET;
    public static final String NETWORK = AttemptNaming.NETWORK;

    private OpenShiftNaming() {}

    public static String attemptHash(ExecutionCommand command) {
        return AttemptNaming.attemptHash(command);
    }

    public static String jobName(ExecutionCommand command) {
        return AttemptNaming.name(command);
    }

    /** nativeId = {@code namespace/jobName/uid}: the uid tells a replaced Job of the same name apart. */
    public static String nativeId(String namespace, String jobName, String uid) {
        return namespace + "/" + jobName + "/" + uid;
    }

    public static String[] parse(String nativeId) {
        String[] parts = nativeId == null ? new String[0] : nativeId.split("/", 3);
        if (parts.length != 3) {
            throw new IllegalArgumentException("Not an OpenShift native id");
        }
        return parts;
    }
}
