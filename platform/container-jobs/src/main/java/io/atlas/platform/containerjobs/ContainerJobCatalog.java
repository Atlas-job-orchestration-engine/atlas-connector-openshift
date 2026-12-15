package io.atlas.platform.containerjobs;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/**
 * An agent's registered job definitions, by name; immutable after start.
 *
 * <p>Catalog files are plain YAML (never Spring configuration: {@code ${VAR}} in a shell command must
 * reach the shell untouched):
 * <pre>
 * registry: ghcr.io/atlas-job-orchestration-engine          # replaces {registry} in images; ATLAS_IMAGE_REGISTRY overrides it
 * definitions:
 *   codebase-health:
 *     image: "{registry}/atlas-apps/codebase-health@sha256:..."
 *     command: [python, /app/main.py]
 *     allowedEnv: [MAX_TODOS]
 *     deadlineSeconds: 300
 * </pre>
 * With {@code requireDigest} (production) every image must be pinned by digest, or the agent refuses to start.
 */
public final class ContainerJobCatalog {
    private final Map<String, ContainerJobDefinition> definitions;

    public ContainerJobCatalog(Collection<ContainerJobDefinition> definitions) {
        var byName = new TreeMap<String, ContainerJobDefinition>();
        for (ContainerJobDefinition definition : definitions) {
            if (byName.put(definition.name(), definition) != null) {
                throw new IllegalArgumentException("Duplicate job definition " + definition.name());
            }
        }
        this.definitions = Map.copyOf(byName);
    }

    public Optional<ContainerJobDefinition> find(String name) {
        return Optional.ofNullable(definitions.get(name));
    }

    public Set<String> names() {
        return new TreeMap<>(definitions).keySet();
    }

    public Collection<ContainerJobDefinition> all() {
        return new TreeMap<>(definitions).values();
    }

    record File(String registry, Map<String, Entry> definitions) {}

    record Entry(String image, List<String> command, Map<String, String> env, List<String> allowedEnv,
                 Integer deadlineSeconds, String cpu, String memory, String pullPolicy, Boolean network) {}

    /**
     * Loads and merges catalog files.
     *
     * @param registryOverride if not blank, used for {registry} instead of each file's {@code registry}
     */
    public static ContainerJobCatalog load(List<Path> files, String registryOverride, boolean requireDigest) {
        ObjectMapper yaml = new ObjectMapper(new YAMLFactory())
                .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
        var all = new java.util.ArrayList<ContainerJobDefinition>();
        for (Path path : files) {
            File file;
            try {
                file = yaml.readValue(Files.readString(path), File.class);
            } catch (IOException error) {
                throw new IllegalStateException("Cannot read job catalog " + path + ": " + error.getMessage(), error);
            }
            if (file == null || file.definitions() == null) {
                continue;
            }
            String registry = registryOverride != null && !registryOverride.isBlank() ? registryOverride : file.registry();
            file.definitions().forEach((name, e) -> {
                String image = e.image();
                if (image != null && image.contains("{registry}")) {
                    if (registry == null || registry.isBlank()) {
                        throw new IllegalStateException(path + ": " + name + " uses {registry} but no registry is set");
                    }
                    image = image.replace("{registry}", registry.replaceAll("/+$", ""));
                }
                var definition = new ContainerJobDefinition(name, image, e.command(), e.env(),
                        e.allowedEnv() == null ? Set.of() : Set.copyOf(e.allowedEnv()),
                        e.deadlineSeconds() == null ? 600 : e.deadlineSeconds(), e.cpu(), e.memory(),
                        e.pullPolicy(), Boolean.TRUE.equals(e.network()));
                if (requireDigest && !definition.pinnedByDigest()) {
                    throw new IllegalStateException(path + ": " + name + " image " + definition.image()
                            + " is not pinned by digest (required in this environment)");
                }
                all.add(definition);
            });
        }
        return new ContainerJobCatalog(all);
    }

    /** Comma-separated paths, as given in configuration. */
    public static List<Path> paths(String commaSeparated) {
        return java.util.Arrays.stream(commaSeparated.split(","))
                .map(String::trim).filter(s -> !s.isEmpty()).map(Path::of).toList();
    }
}
