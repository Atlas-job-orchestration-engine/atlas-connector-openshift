package io.atlas.openshift.adapter;

import java.util.Objects;
import java.util.Set;

/**
 * The one target this agent serves: Atlas target {@code targetRef} at {@code targetVersion} is the
 * namespace {@code namespace}; only the listed tenants and applications may run here.
 *
 * @param runAsUser     UID for job pods, or null to let the platform assign one (OpenShift
 *                      {@code restricted-v2} gives every namespace its own UID range and refuses pinned UIDs
 *                      outside it; vanilla Kubernetes needs one for images that default to root)
 * @param jobTtlSeconds how long a finished Job (and its pod's exit code) stays readable before Kubernetes
 *                      deletes it, or null for {@link #DEFAULT_JOB_TTL_SECONDS}. It is how long the agent may be
 *                      down and still report a finished attempt's real outcome instead of UNKNOWN, so keep it
 *                      longer than your worst agent outage.
 */
public record OpenShiftTarget(
        String targetRef,
        int targetVersion,
        String namespace,
        Set<String> tenants,
        Set<String> applications,
        Long runAsUser,
        Integer jobTtlSeconds) {
    public static final int DEFAULT_JOB_TTL_SECONDS = 86_400;
    static final int MIN_JOB_TTL_SECONDS = 600;
    static final int MAX_JOB_TTL_SECONDS = 7 * 86_400;

    public OpenShiftTarget {
        Objects.requireNonNull(targetRef, "targetRef");
        Objects.requireNonNull(namespace, "namespace");
        if (targetVersion < 1) {
            throw new IllegalArgumentException("targetVersion must be >= 1");
        }
        tenants = tenants == null ? Set.of() : Set.copyOf(tenants);
        applications = applications == null ? Set.of() : Set.copyOf(applications);
        if (tenants.isEmpty()) {
            throw new IllegalArgumentException("At least one tenant must be allowed");
        }
        if (runAsUser != null && runAsUser < 1) {
            throw new IllegalArgumentException("runAsUser must be a non-root UID (>= 1) or unset");
        }
        jobTtlSeconds = jobTtlSeconds == null ? DEFAULT_JOB_TTL_SECONDS : jobTtlSeconds;
        if (jobTtlSeconds < MIN_JOB_TTL_SECONDS || jobTtlSeconds > MAX_JOB_TTL_SECONDS) {
            throw new IllegalArgumentException(
                    "jobTtlSeconds must be " + MIN_JOB_TTL_SECONDS + ".." + MAX_JOB_TTL_SECONDS);
        }
    }

    /** Backwards-compatible: the default job TTL. */
    public OpenShiftTarget(
            String targetRef,
            int targetVersion,
            String namespace,
            Set<String> tenants,
            Set<String> applications,
            Long runAsUser) {
        this(targetRef, targetVersion, namespace, tenants, applications, runAsUser, null);
    }

    /** The platform-neutral part, used by the shared catalog admission. */
    public io.atlas.platform.containerjobs.AgentScope scope() {
        return new io.atlas.platform.containerjobs.AgentScope(targetRef, targetVersion, tenants, applications);
    }
}
