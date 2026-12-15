package io.atlas.platform.containerjobs;

import java.util.Objects;
import java.util.Set;

/**
 * What one agent serves: Atlas target {@code targetRef} at {@code targetVersion}, for the listed
 * tenants and (if any are listed) applications only.
 */
public record AgentScope(String targetRef, int targetVersion, Set<String> tenants, Set<String> applications) {
    public AgentScope {
        Objects.requireNonNull(targetRef, "targetRef");
        if (targetVersion < 1) {
            throw new IllegalArgumentException("targetVersion must be >= 1");
        }
        tenants = tenants == null ? Set.of() : Set.copyOf(tenants);
        applications = applications == null ? Set.of() : Set.copyOf(applications);
        if (tenants.isEmpty()) {
            throw new IllegalArgumentException("At least one tenant must be allowed");
        }
    }
}
