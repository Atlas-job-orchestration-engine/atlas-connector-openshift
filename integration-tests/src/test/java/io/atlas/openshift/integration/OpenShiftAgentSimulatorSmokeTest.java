package io.atlas.openshift.integration;

import static org.junit.jupiter.api.Assertions.*;

import io.atlas.platform.contracts.ExecutionObservation;
import io.atlas.platform.contracts.WorkerRoute;
import io.atlas.platform.testkit.MockAtlas;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * The same agent assembly in its local-simulator profile (no cluster): runtime behaviour for the
 * UCS simulator scenarios. Enable with -Datlas.openshift.simulator-smoke=true and a lane whose agent
 * runs with SPRING_PROFILES_ACTIVE=local-simulator (see docs/VERIFY.md §5).
 */
@EnabledIfSystemProperty(named = "atlas.openshift.simulator-smoke", matches = "true")
class OpenShiftAgentSimulatorSmokeTest {
    static final WorkerRoute ROUTE = WorkerRoute.of("OPENSHIFT",
            System.getProperty("atlas.openshift.lane", "local-sim"), "CONTAINER_JOB");

    @Test
    void simulatorScenariosFollowTheUcsRules() throws Exception {
        try (var atlas = new MockAtlas(System.getProperty("atlas.kafka", "127.0.0.1:39192"), List.of(ROUTE))) {
            var succeed = atlas.command(ROUTE, "succeed");
            var fail = atlas.command(ROUTE, "fail");
            var reject = atlas.command(ROUTE, "reject");
            var uncertain = atlas.command(ROUTE, "uncertain");
            var cancelled = atlas.command(ROUTE, "succeed");
            var expected = Map.of(
                    succeed.path("attemptId").asText(), List.of("SUBMITTING", "SUBMITTED", "RUNNING", "SUCCEEDED"),
                    fail.path("attemptId").asText(), List.of("SUBMITTING", "SUBMITTED", "RUNNING", "FAILED"),
                    reject.path("attemptId").asText(), List.of("SUBMITTING", "FAILED"),
                    uncertain.path("attemptId").asText(), List.of("SUBMITTING", "UNKNOWN"),
                    cancelled.path("attemptId").asText(), List.of("SUBMITTING", "CANCELLED"));
            atlas.send(ROUTE, atlas.cancel(cancelled));                 // cancel arrives before the request
            for (var c : List.of(succeed, fail, reject, uncertain, cancelled)) {
                atlas.send(ROUTE, c);
            }
            atlas.send(ROUTE, succeed);                                  // duplicate delivery
            atlas.send(ROUTE, succeed.deepCopy().put("eventId", UUID.randomUUID().toString()));

            var seen = new LinkedHashMap<String, LinkedHashMap<String, ExecutionObservation>>();
            int total = expected.values().stream().mapToInt(List::size).sum();
            Instant deadline = Instant.now().plusSeconds(60);
            while (Instant.now().isBefore(deadline)
                    && seen.values().stream().mapToInt(Map::size).sum() < total) {
                for (var r : atlas.poll(Duration.ofMillis(300))) {
                    seen.computeIfAbsent(r.observation().attemptId(), k -> new LinkedHashMap<>())
                            .putIfAbsent(r.observation().eventId(), r.observation());
                }
            }
            Thread.sleep(3_000);
            for (var r : atlas.poll(Duration.ofMillis(500))) {
                seen.computeIfAbsent(r.observation().attemptId(), k -> new LinkedHashMap<>())
                        .putIfAbsent(r.observation().eventId(), r.observation());
            }
            expected.forEach((attempt, statuses) -> {
                var events = List.copyOf(seen.getOrDefault(attempt, new LinkedHashMap<>()).values());
                System.out.println(attempt.substring(0, 8) + " " + events.stream().map(ExecutionObservation::executionStatus).toList());
                assertEquals(statuses, events.stream().map(ExecutionObservation::executionStatus).toList());
                assertTrue(events.stream().allMatch(e -> "SIMULATOR".equals(e.evidence().source())
                        || "WORKER_LEDGER".equals(e.evidence().source())));
            });
        }
    }
}
