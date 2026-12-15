package io.atlas.openshift.integration;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionObservation;
import io.atlas.platform.contracts.WorkerRoute;
import io.atlas.platform.testkit.MockAtlas;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * Drives a RUNNING agent (in kind or as a local process) through Kafka exactly as Atlas would:
 * different registered container jobs, a duplicate delivery, a cancel, rejected commands, and the
 * agent heartbeat. Enable with -Datlas.openshift.smoke=true (see connectors/openshift/docs/VERIFY.md).
 */
@EnabledIfSystemProperty(named = "atlas.openshift.smoke", matches = "true")
class OpenShiftAgentSmokeTest {
    static final String LANE = System.getProperty("atlas.openshift.lane", "kind-atlas-agents");
    static final WorkerRoute ROUTE = WorkerRoute.of("OPENSHIFT", LANE, "CONTAINER_JOB");
    static final Set<String> TERMINAL = Set.of("SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT", "UNKNOWN");

    record Case(String name, ObjectNode command, String expectedTerminal, String evidenceContains) {
        String attemptId() {
            return command.path("attemptId").asText();
        }
    }

    @Test
    void agentRunsDifferentContainerJobsAndReportsOrderedEvidence() throws Exception {
        String broker = System.getProperty("atlas.kafka", "127.0.0.1:39192");
        try (var atlas = new MockAtlas(broker, List.of(ROUTE))) {
            var cases = new ArrayList<Case>();
            cases.add(new Case("hello (busybox, allowed env)", job(atlas, "hello", Map.of("WHO", "atlas-smoke")), "SUCCEEDED", "exit=0"));
            cases.add(new Case("exit-code 7", job(atlas, "exit-code", Map.of("CODE", "7")), "FAILED", "exit=7"));
            cases.add(new Case("deadline 8 s", job(atlas, "deadline", Map.of()), "TIMED_OUT", "deadline"));
            cases.add(new Case("missing image", job(atlas, "missing-image", Map.of()), "FAILED", "ErrImageNeverPull"));
            cases.add(new Case("codebase-health app", job(atlas, "codebase-health", Map.of("MAX_TODOS", "50")), "SUCCEEDED", "exit=0"));
            cases.add(new Case("host-benchmark app", job(atlas, "host-benchmark", Map.of()), "SUCCEEDED", "exit=0"));
            var sleeper = new Case("long-sleep then cancel", job(atlas, "long-sleep", Map.of()), "CANCELLED", "deleted on cancel");
            cases.add(sleeper);

            for (Case c : cases) {
                atlas.send(ROUTE, c.command());
            }
            Case hello = cases.getFirst();
            atlas.send(ROUTE, hello.command());                                                       // same event again
            atlas.send(ROUTE, hello.command().deepCopy().put("eventId", UUID.randomUUID().toString())); // same attempt, new event

            // Refused (answered FAILED / SUBMISSION_REJECTED, never run): unknown definition, foreign target, env not allowed.
            var rejected = List.of(job(atlas, "rm-rf-everything", Map.of()),
                    job(atlas, "hello", Map.of()).put("targetRef", "someone-elses-namespace"),
                    job(atlas, "hello", Map.of("LD_PRELOAD", "/tmp/x.so")));
            for (ObjectNode r : rejected) {
                atlas.send(ROUTE, r);
            }

            var seen = new LinkedHashMap<String, LinkedHashMap<String, ExecutionObservation>>();
            Instant deadline = Instant.now().plusSeconds(240);
            boolean cancelSent = false;
            while (Instant.now().isBefore(deadline)) {
                for (var record : atlas.poll(Duration.ofMillis(500))) {
                    var o = record.observation();
                    assertEquals(ROUTE.observationTopic(), record.topic());
                    assertEquals(o.tenantId() + ":" + o.jobRunId(), record.key());
                    assertEquals(ROUTE.workerId(), o.workerId());
                    seen.computeIfAbsent(o.attemptId(), k -> new LinkedHashMap<>()).putIfAbsent(o.eventId(), o);
                }
                if (!cancelSent && statuses(seen, sleeper).contains("RUNNING")) {
                    atlas.send(ROUTE, atlas.cancel(sleeper.command()));
                    cancelSent = true;
                }
                if (cases.stream().allMatch(c -> !statuses(seen, c).isEmpty()
                        && TERMINAL.contains(statuses(seen, c).getLast()))) {
                    Thread.sleep(3_000);                                         // anything late would show now
                    for (var record : atlas.poll(Duration.ofMillis(500))) {
                        var o = record.observation();
                        seen.computeIfAbsent(o.attemptId(), k -> new LinkedHashMap<>()).putIfAbsent(o.eventId(), o);
                    }
                    break;
                }
            }

            System.out.println("\n=== OpenShift agent smoke: lane " + LANE + " ===");
            for (Case c : cases) {
                var events = List.copyOf(seen.getOrDefault(c.attemptId(), new LinkedHashMap<>()).values());
                System.out.printf("%-30s %-55s %s%n", c.name(), statuses(seen, c),
                        events.isEmpty() ? "" : events.getLast().nativeExecutionId() + " | " + events.getLast().evidence().reference());
            }

            for (Case c : cases) {
                var events = List.copyOf(seen.getOrDefault(c.attemptId(), new LinkedHashMap<>()).values());
                var statuses = statuses(seen, c);
                assertFalse(events.isEmpty(), c.name() + ": no observations");
                assertEquals("SUBMITTING", statuses.getFirst(), c.name());
                assertEquals("SUBMITTED", statuses.get(1), c.name());
                assertEquals(c.expectedTerminal(), statuses.getLast(), c.name() + " " + statuses);
                assertTrue(statuses.subList(2, statuses.size() - 1).stream().allMatch("RUNNING"::equals), c.name() + " " + statuses);
                for (int i = 0; i < events.size(); i++) {
                    assertEquals(i + 1L, events.get(i).observationSequence(), c.name() + ": gap in sequence");
                }
                String nativeId = events.get(1).nativeExecutionId();
                assertNotNull(nativeId);
                assertTrue(events.subList(1, events.size()).stream().allMatch(e -> nativeId.equals(e.nativeExecutionId())),
                        c.name() + ": native identity changed");
                assertEquals("KUBERNETES_API", events.getLast().evidence().source());
                assertTrue(events.getLast().evidence().reference().contains(c.evidenceContains()),
                        c.name() + ": " + events.getLast().evidence().reference());
            }
            assertEquals(cases.stream().map(c -> statuses(seen, c).size() > 1 ? List.copyOf(seen.get(c.attemptId()).values()).get(1).nativeExecutionId() : c.name()).distinct().count(),
                    cases.size(), "every attempt has its own Job");
            var reasons = List.of("UNKNOWN_DEFINITION", "UNKNOWN_TARGET_OR_VERSION", "ENV_NOT_ALLOWED");
            for (int i = 0; i < rejected.size(); i++) {
                var answer = seen.get(rejected.get(i).path("attemptId").asText());
                assertNotNull(answer, "refused command " + reasons.get(i) + " got no answer");
                var only = List.copyOf(answer.values());
                assertEquals(1, only.size(), reasons.get(i) + ": " + only);
                assertEquals("FAILED", only.getFirst().executionStatus());
                assertEquals("SUBMISSION_REJECTED", only.getFirst().observationKind());
                assertEquals(reasons.get(i), only.getFirst().evidence().reference());
            }
            var beats = atlas.heartbeats();
            assertFalse(beats.isEmpty(), "no CONNECTOR_HEARTBEAT seen");
            var beat = ContractJson.mapper().readTree(beats.getLast());
            System.out.println("last heartbeat: health=" + beat.path("health").asText() + " (" + beat.path("healthDetail").asText()
                    + "), beat #" + beat.path("beat").asLong() + ", attemptsByState=" + beat.path("attemptsByState"));
            assertEquals("OK", beat.path("health").asText());
        }
    }

    static ObjectNode job(MockAtlas atlas, String definition, Map<String, String> env) {
        var parameters = ContractJson.mapper().createObjectNode().put("definition", definition);
        if (!env.isEmpty()) {
            var e = parameters.putObject("env");
            env.forEach(e::put);
        }
        return atlas.command(ROUTE, LANE, parameters);
    }

    static List<String> statuses(Map<String, LinkedHashMap<String, ExecutionObservation>> seen, Case c) {
        return seen.getOrDefault(c.attemptId(), new LinkedHashMap<>()).values().stream()
                .map(ExecutionObservation::executionStatus).toList();
    }
}
