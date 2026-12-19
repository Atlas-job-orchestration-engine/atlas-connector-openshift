package io.atlas.openshift.adapter;

import java.util.Objects;
import java.util.Set;

/**
 * The one target this agent serves: Atlas target {@code targetRef} at {@code targetVersion} is the
 * namespace {@code namespace}; only the listed tenants and applications may run here.
 *
 * @param runAsUser UID for job pods, or null to let the platform assign one (OpenShift
 *                  {@code restricted-v2} gives every namespace its own UID range and refuses pinned UIDs;
 *                  vanilla Kubernetes needs one for images that default to root)
 */
public record OpenShiftTarget(
        String targetRef,
        int targetVersion,
        String namespace,
        Set<String> tenants,
        Set<String> applications,
        Long runAsUser) {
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
    }

    /** The platform-neutral part, used by the shared catalog admission. */
    public io.atlas.platform.containerjobs.AgentScope scope() {
        return new io.atlas.platform.containerjobs.AgentScope(targetRef, targetVersion, tenants, applications);
    }
}
