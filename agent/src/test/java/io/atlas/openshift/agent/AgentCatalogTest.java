package io.atlas.openshift.agent;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class AgentCatalogTest {
    static final String CATALOGS = "../catalog/container-jobs.yaml,../catalog/smoke-tests.yaml";

    private static OpenShiftAgent.AgentProperties properties(String files, String registry, boolean digest, Long uid) {
        return new OpenShiftAgent.AgentProperties(
                "team-a",
                "team-a",
                null,
                null,
                Set.of("atlas"),
                Set.of(),
                null,
                null,
                files,
                registry,
                digest,
                uid,
                null);
    }

    /** The shared catalog loads as baked into the image, and shell text such as ${CODE:-3} stays verbatim. */
    @Test
    void loadsTheSharedCatalogWithoutResolvingShellText() {
        var catalog = properties(CATALOGS, "localhost", false, 65534L).catalog();
        assertTrue(catalog.names().containsAll(List.of("simple-success", "codebase-health", "exit-code", "hello")));
        var exitCode = catalog.find("exit-code").orElseThrow();
        assertTrue(
                exitCode.command().getLast().contains("exit ${CODE:-3}"),
                exitCode.command().toString());
        assertEquals(
                "localhost/atlas-apps/host-benchmark:1",
                catalog.find("host-benchmark").orElseThrow().image());
        assertEquals("team-a", properties(CATALOGS, null, false, null).target().targetRef());
        assertNull(properties(CATALOGS, null, false, null).target().runAsUser());
    }

    @Test
    void refusesToStartWithoutACatalogOrWithUnpinnedImagesInProduction() {
        assertThrows(
                IllegalStateException.class,
                () -> properties("/does/not/exist.yaml", null, false, null).catalog());
        assertThrows(
                IllegalStateException.class,
                () -> properties(CATALOGS, null, true, null).catalog());
    }
}
