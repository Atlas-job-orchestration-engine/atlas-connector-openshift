package io.atlas.platform.containerjobs;

import com.fasterxml.jackson.databind.JsonNode;
import io.atlas.platform.contracts.CommandAdmission;
import io.atlas.platform.contracts.CommandRejectedException;
import io.atlas.platform.contracts.ExecutionCommand;
import java.util.Iterator;
import java.util.Map;
import java.util.TreeMap;

/**
 * Admits only commands for this agent's scope, with parameters
 * {@code {"definition": "<registered name>", "env": {"NAME": "value", ...}}} where every env name is
 * allowed by that definition. Refusals ({@link CommandRejectedException}) are answered to Atlas as
 * FAILED with the reason code.
 */
public final class CatalogAdmission implements CommandAdmission {
    static final int MAX_ENV_VALUE = 256;
    private final AgentScope scope;
    private final ContainerJobCatalog catalog;

    public CatalogAdmission(AgentScope scope, ContainerJobCatalog catalog) {
        this.scope = scope;
        this.catalog = catalog;
    }

    @Override
    public void admit(ExecutionCommand command) {
        if (!scope.tenants().contains(command.tenantId())
                || (!scope.applications().isEmpty() && !scope.applications().contains(command.applicationId()))) {
            throw new CommandRejectedException("TENANT_OR_APPLICATION_NOT_ALLOWED");
        }
        if (!scope.targetRef().equals(command.targetRef()) || scope.targetVersion() != command.targetVersion()) {
            throw new CommandRejectedException("UNKNOWN_TARGET_OR_VERSION");
        }
        if (command.requestsExecution()) {
            definitionOf(command);
        }
    }

    /** The registered definition a valid command asks for; throws with a reason code otherwise. */
    public ContainerJobDefinition definitionOf(ExecutionCommand command) {
        JsonNode parameters = command.parameters();
        JsonNode name = parameters.path("definition");
        if (!name.isTextual()) {
            throw new CommandRejectedException("DEFINITION_REQUIRED");
        }
        ContainerJobDefinition definition = catalog.find(name.asText())
                .orElseThrow(() -> new CommandRejectedException("UNKNOWN_DEFINITION"));
        for (Iterator<String> fields = parameters.fieldNames(); fields.hasNext(); ) {
            String field = fields.next();
            if (!field.equals("definition") && !field.equals("env")) {
                throw new CommandRejectedException("UNSUPPORTED_PARAMETER");
            }
        }
        JsonNode env = parameters.path("env");
        if (!env.isMissingNode()) {
            if (!env.isObject()) {
                throw new CommandRejectedException("INVALID_ENV");
            }
            for (Iterator<Map.Entry<String, JsonNode>> it = env.fields(); it.hasNext(); ) {
                var entry = it.next();
                if (!definition.allowedEnv().contains(entry.getKey())) {
                    throw new CommandRejectedException("ENV_NOT_ALLOWED");
                }
                JsonNode value = entry.getValue();
                if (!value.isTextual() || value.asText().length() > MAX_ENV_VALUE
                        || value.asText().chars().anyMatch(Character::isISOControl)) {
                    throw new CommandRejectedException("INVALID_ENV_VALUE");
                }
            }
        }
        return definition;
    }

    /**
     * The environment the workload gets: the definition's env, the command's allowed overrides, then
     * {@code ATLAS_JOB_RUN_ID} and {@code ATLAS_ATTEMPT_ID} (which nothing can override).
     */
    public static Map<String, String> environment(ExecutionCommand command, ContainerJobDefinition definition) {
        Map<String, String> env = new TreeMap<>(definition.env());
        command.parameters().path("env").fields().forEachRemaining(e -> env.put(e.getKey(), e.getValue().asText()));
        env.put("ATLAS_JOB_RUN_ID", command.jobRunId());
        env.put("ATLAS_ATTEMPT_ID", command.attemptId());
        return env;
    }
}
