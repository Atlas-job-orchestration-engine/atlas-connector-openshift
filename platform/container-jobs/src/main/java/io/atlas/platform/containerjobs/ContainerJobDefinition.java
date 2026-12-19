package io.atlas.platform.containerjobs;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * A registered, approved container workload, independent of where it runs. A Kubernetes/OpenShift
 * agent turns it into a Job, a Docker-host agent (EC2, VM) into a container; any other connector that
 * runs OCI images maps the same fields. Commands pick a definition by name and may set only the env
 * names in {@code allowedEnv}: image, command, resources, deadline and network come from here, never
 * from Kafka (UCS §13: no arbitrary scripts or images).
 *
 * @param pullPolicy {@code Always}, {@code IfNotPresent} or {@code Never} (Kubernetes names; Docker maps them)
 * @param network    false (default): the workload gets no network at all
 */
public record ContainerJobDefinition(
        String name,
        String image,
        List<String> command,
        Map<String, String> env,
        Set<String> allowedEnv,
        int deadlineSeconds,
        String cpu,
        String memory,
        String pullPolicy,
        boolean network) {
    private static final Pattern NAME = Pattern.compile("[a-z0-9]([a-z0-9-]{0,40}[a-z0-9])?");
    private static final Pattern ENV = Pattern.compile("[A-Z_][A-Z0-9_]{0,62}");
    private static final Pattern CPU = Pattern.compile("([0-9]+)m|[0-9]+(\\.[0-9]+)?");
    private static final Pattern MEMORY = Pattern.compile("([0-9]+)(Ki|Mi|Gi)");

    public ContainerJobDefinition {
        Objects.requireNonNull(name, "name");
        if (!NAME.matcher(name).matches()) {
            throw new IllegalArgumentException("Invalid job definition name: " + name);
        }
        if (image == null || image.isBlank() || image.contains(" ") || image.contains("{")) {
            throw new IllegalArgumentException("Job definition " + name + " needs a concrete image");
        }
        command = command == null ? List.of() : List.copyOf(command);
        env = env == null ? Map.of() : Map.copyOf(env);
        allowedEnv = allowedEnv == null ? Set.of() : Set.copyOf(allowedEnv);
        for (String key : env.keySet()) {
            requireEnvName(name, key);
        }
        for (String key : allowedEnv) {
            requireEnvName(name, key);
        }
        if (deadlineSeconds < 1 || deadlineSeconds > 86_400) {
            throw new IllegalArgumentException("Job definition " + name + ": deadlineSeconds must be 1..86400");
        }
        cpu = cpu == null || cpu.isBlank() ? "500m" : cpu;
        memory = memory == null || memory.isBlank() ? "256Mi" : memory;
        if (!CPU.matcher(cpu).matches() || !MEMORY.matcher(memory).matches()) {
            throw new IllegalArgumentException("Job definition " + name + ": cpu like 500m or 1, memory like 256Mi");
        }
        pullPolicy = pullPolicy == null || pullPolicy.isBlank() ? "IfNotPresent" : pullPolicy;
        if (!Set.of("Always", "IfNotPresent", "Never").contains(pullPolicy)) {
            throw new IllegalArgumentException("Job definition " + name + ": invalid pullPolicy " + pullPolicy);
        }
    }

    /** True if the image is pinned to an immutable digest ({@code ...@sha256:...}). */
    public boolean pinnedByDigest() {
        return image.contains("@sha256:");
    }

    /** CPU as cores, e.g. {@code 500m} → 0.5 (for {@code docker run --cpus}). */
    public BigDecimal cpuCores() {
        return cpu.endsWith("m")
                ? new BigDecimal(cpu.substring(0, cpu.length() - 1)).movePointLeft(3)
                : new BigDecimal(cpu);
    }

    /** Memory in bytes, e.g. {@code 256Mi} → 268435456 (for {@code docker run --memory}). */
    public long memoryBytes() {
        var m = MEMORY.matcher(memory);
        m.matches();
        long value = Long.parseLong(m.group(1));
        return switch (m.group(2)) {
            case "Ki" -> value << 10;
            case "Mi" -> value << 20;
            default -> value << 30;
        };
    }

    private static void requireEnvName(String definition, String key) {
        if (!ENV.matcher(key).matches() || key.startsWith("ATLAS_")) {
            throw new IllegalArgumentException("Job definition " + definition + ": invalid env name " + key);
        }
    }
}
