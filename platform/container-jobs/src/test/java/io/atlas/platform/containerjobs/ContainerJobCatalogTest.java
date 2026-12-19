package io.atlas.platform.containerjobs;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.CommandRejectedException;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionCommand;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class ContainerJobCatalogTest {
    static final Path PRODUCTION = Path.of("../../catalog/container-jobs.yaml");
    static final Path SMOKE = Path.of("../../catalog/smoke-tests.yaml");

    @Test
    void theSharedCatalogHoldsTheSevenPortableJobsWithTheRegistryApplied() {
        var catalog = ContainerJobCatalog.load(List.of(PRODUCTION), "registry.example.com/atlas", false);
        assertEquals(
                Set.of(
                        "simple-success",
                        "delayed-success",
                        "simulated-failure",
                        "parallel-batch",
                        "codebase-health",
                        "host-benchmark",
                        "run-history-report"),
                catalog.names());
        assertEquals(
                "registry.example.com/atlas/atlas-apps/codebase-health:1",
                catalog.find("codebase-health").orElseThrow().image());
        assertTrue(catalog.find("run-history-report").orElseThrow().network());
        assertFalse(catalog.find("simple-success").orElseThrow().network());
        // shell text is not touched by the loader
        var smoke = ContainerJobCatalog.load(List.of(PRODUCTION, SMOKE), null, false);
        assertTrue(smoke.find("exit-code").orElseThrow().command().get(2).contains("exit ${CODE:-3}"));
        assertEquals(12, smoke.names().size());
    }

    @Test
    void productionRequiresImagesPinnedByDigest(@org.junit.jupiter.api.io.TempDir Path dir) throws Exception {
        var error = assertThrows(
                IllegalStateException.class, () -> ContainerJobCatalog.load(List.of(PRODUCTION), null, true));
        assertTrue(error.getMessage().contains("not pinned by digest"), error.getMessage());

        Path pinned = dir.resolve("pinned.yaml");
        Files.writeString(pinned, """
                registry: r.example.com
                definitions:
                  hello:
                    image: "{registry}/base/busybox@sha256:%s"
                    command: [sh, -c, 'echo hi']
                """.formatted("a".repeat(64)));
        assertTrue(ContainerJobCatalog.load(List.of(pinned), null, true)
                .find("hello")
                .orElseThrow()
                .pinnedByDigest());
    }

    @Test
    void rejectsUnknownFieldsDuplicatesAndMissingRegistry(@org.junit.jupiter.api.io.TempDir Path dir) throws Exception {
        Path typo = dir.resolve("typo.yaml");
        Files.writeString(typo, "definitions:\n  a:\n    image: busybox\n    comand: [sh]\n");
        assertThrows(IllegalStateException.class, () -> ContainerJobCatalog.load(List.of(typo), null, false));
        Path noRegistry = dir.resolve("noreg.yaml");
        Files.writeString(noRegistry, "definitions:\n  a:\n    image: \"{registry}/x:1\"\n");
        assertThrows(IllegalStateException.class, () -> ContainerJobCatalog.load(List.of(noRegistry), null, false));
        assertThrows(
                IllegalArgumentException.class,
                () -> ContainerJobCatalog.load(List.of(PRODUCTION, PRODUCTION), null, false));
    }

    @Test
    void resourcesConvertForEveryPlatform() {
        var d = new ContainerJobDefinition("x", "img:1", null, null, null, 60, "250m", "64Mi", null, false);
        assertEquals(new BigDecimal("0.250"), d.cpuCores());
        assertEquals(64L << 20, d.memoryBytes());
        assertEquals("IfNotPresent", d.pullPolicy());
        assertThrows(
                IllegalArgumentException.class,
                () -> new ContainerJobDefinition(
                        "x", "img:1", null, null, Set.of("ATLAS_X"), 60, null, null, null, false));
        for (String zero : List.of("0m", "0")) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> new ContainerJobDefinition("x", "img:1", null, null, null, 60, zero, null, null, false));
        }
        assertThrows(
                IllegalArgumentException.class,
                () -> new ContainerJobDefinition("x", "img:1", null, null, null, 60, null, "0Mi", null, false));
    }

    /** A caller may never be handed a variable that loads code, swaps programs or redirects traffic. */
    @Test
    void allowedEnvNeverIncludesCodeLoadingOrTrafficRedirectingNames() {
        for (String name : List.of(
                "LD_PRELOAD",
                "PATH",
                "PYTHONPATH",
                "NODE_OPTIONS",
                "JAVA_TOOL_OPTIONS",
                "HTTPS_PROXY",
                "REQUESTS_CA_BUNDLE",
                "BASH_ENV")) {
            var error = assertThrows(
                    IllegalArgumentException.class,
                    () -> new ContainerJobDefinition(
                            "x", "img:1", null, null, Set.of("WHO", name), 60, null, null, null, false));
            assertTrue(error.getMessage().contains(name), error.getMessage());
        }
        // the catalog author may still fix such a value: the caller cannot change it
        var fixed = new ContainerJobDefinition(
                "x", "img:1", null, java.util.Map.of("PYTHONPATH", "/app"), Set.of("WHO"), 60, null, null, null, false);
        assertEquals("/app", fixed.env().get("PYTHONPATH"));
    }

    @Test
    void admissionAcceptsOnlyRegisteredDefinitionsAndAllowedEnv() throws Exception {
        var catalog = ContainerJobCatalog.load(List.of(PRODUCTION), null, false);
        var admission = new CatalogAdmission(new AgentScope("lane-a", 1, Set.of("atlas"), Set.of("atlas")), catalog);

        ExecutionCommand ok =
                command("lane-a", "atlas", "{\"definition\":\"host-benchmark\",\"env\":{\"SECONDS_PER_TEST\":\"1\"}}");
        admission.admit(ok);
        var env = CatalogAdmission.environment(ok, admission.definitionOf(ok));
        assertEquals("1", env.get("SECONDS_PER_TEST"));
        assertEquals(ok.attemptId(), env.get("ATLAS_ATTEMPT_ID"));

        assertReason("UNKNOWN_DEFINITION", admission, command("lane-a", "atlas", "{\"definition\":\"rm-rf\"}"));
        assertReason(
                "ENV_NOT_ALLOWED",
                admission,
                command("lane-a", "atlas", "{\"definition\":\"simple-success\",\"env\":{\"X\":\"1\"}}"));
        assertReason(
                "UNSUPPORTED_PARAMETER",
                admission,
                command("lane-a", "atlas", "{\"definition\":\"simple-success\",\"image\":\"evil\"}"));
        assertReason("DEFINITION_REQUIRED", admission, command("lane-a", "atlas", "{}"));
        assertReason(
                "UNKNOWN_TARGET_OR_VERSION",
                admission,
                command("lane-b", "atlas", "{\"definition\":\"simple-success\"}"));
        assertReason(
                "TENANT_OR_APPLICATION_NOT_ALLOWED",
                admission,
                command("lane-a", "other", "{\"definition\":\"simple-success\"}"));
        assertReason(
                "INVALID_ENV_VALUE",
                admission,
                command(
                        "lane-a",
                        "atlas",
                        "{\"definition\":\"host-benchmark\",\"env\":{\"SECONDS_PER_TEST\":\"1\\n2\"}}"));
    }

    private static void assertReason(String reason, CatalogAdmission admission, ExecutionCommand command) {
        assertEquals(
                reason,
                assertThrows(CommandRejectedException.class, () -> admission.admit(command))
                        .getMessage());
    }

    private static ExecutionCommand command(String target, String tenant, String parameters) throws Exception {
        var mapper = ContractJson.mapper();
        try (var in = ContainerJobCatalogTest.class.getResourceAsStream("/fixtures/execution-requested.v1.json")) {
            var node = (ObjectNode) mapper.readTree(in);
            node.put("targetRef", target)
                    .put("targetVersion", 1)
                    .put("tenantId", tenant)
                    .put("applicationId", "atlas");
            node.set("parameters", mapper.readTree(parameters));
            return mapper.treeToValue(node, ExecutionCommand.class);
        }
    }
}
