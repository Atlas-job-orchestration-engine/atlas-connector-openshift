package io.atlas.openshift.adapter;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.containerjobs.CatalogAdmission;
import io.atlas.platform.containerjobs.ContainerJobCatalog;
import io.atlas.platform.containerjobs.ContainerJobDefinition;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.NativeExecutionAdapter.Disposition;
import io.atlas.platform.contracts.NativeObservationAdapter.Status;
import io.atlas.platform.contracts.WorkerRoute;
import io.fabric8.kubernetes.api.model.ContainerStateBuilder;
import io.fabric8.kubernetes.api.model.ContainerStatusBuilder;
import io.fabric8.kubernetes.api.model.EventBuilder;
import io.fabric8.kubernetes.api.model.EventListBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.batch.v1.Job;
import io.fabric8.kubernetes.api.model.batch.v1.JobConditionBuilder;
import io.fabric8.kubernetes.api.model.batch.v1.JobStatusBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

@EnableKubernetesMockClient(crud = true)
class OpenShiftJobAdapterTest {
    static final String NS = "atlas-agents";
    static final WorkerRoute ROUTE = WorkerRoute.of("OPENSHIFT", "kind-atlas-agents", "CONTAINER_JOB");
    static final OpenShiftTarget TARGET =
            new OpenShiftTarget("kind-atlas-agents", 1, NS, Set.of("local"), Set.of(), 65534L);
    static final ContainerJobCatalog CATALOG = new ContainerJobCatalog(List.of(
            new ContainerJobDefinition(
                    "hello",
                    "busybox:1.36",
                    List.of("sh", "-c", "echo hello"),
                    Map.of("GREETING", "hi"),
                    Set.of("WHO"),
                    60,
                    null,
                    null,
                    null,
                    false),
            new ContainerJobDefinition(
                    "report",
                    "localhost/atlas-apps/host-benchmark:1",
                    List.of("python", "/app/main.py"),
                    Map.of(),
                    Set.of("SECONDS_PER_TEST"),
                    300,
                    "1",
                    "512Mi",
                    "Never",
                    true)));

    KubernetesClient client;
    KubernetesMockServer server;
    Instant now = Instant.now(); // the mock server stamps creationTimestamp with the wall clock
    OpenShiftJobAdapter adapter;

    @BeforeEach
    void setUp() {
        adapter = new OpenShiftJobAdapter(
                client, TARGET, CATALOG, Duration.ofSeconds(120), Clock.fixed(now, ZoneOffset.UTC));
    }

    // ------------------------------------------------------------------ admission

    @Test
    void admitsOnlyThisTargetTenantAndRegisteredDefinitions() throws IOException {
        var admission = new CatalogAdmission(TARGET.scope(), CATALOG);
        admission.admit(command("hello", Map.of("WHO", "atlas")));
        assertReason("UNKNOWN_DEFINITION", () -> admission.admit(command("rm-rf", Map.of())));
        assertReason("ENV_NOT_ALLOWED", () -> admission.admit(command("hello", Map.of("PATH", "/evil"))));
        assertReason("INVALID_ENV_VALUE", () -> admission.admit(command("hello", Map.of("WHO", "a\nb"))));
        var foreign = request("hello", Map.of());
        foreign.put("targetRef", "other-namespace");
        assertReason("UNKNOWN_TARGET_OR_VERSION", () -> admission.admit(decode(foreign)));
        var tenant = request("hello", Map.of());
        tenant.put("tenantId", "someone-else");
        tenant.put("idempotencyKey", "x");
        assertReason("TENANT_OR_APPLICATION_NOT_ALLOWED", () -> admission.admit(decode(tenant)));
        var extra = request("hello", Map.of());
        ((ObjectNode) extra.get("parameters")).put("image", "attacker/image");
        assertReason("UNSUPPORTED_PARAMETER", () -> admission.admit(decode(extra)));
    }

    // ------------------------------------------------------------------ submit

    @Test
    void submitCreatesOneHardenedJobAndIsIdempotent() throws IOException {
        var command = command("hello", Map.of("WHO", "atlas"));
        var first = adapter.submit(command);
        assertEquals(Disposition.ACKNOWLEDGED, first.disposition());
        assertTrue(first.nativeId().startsWith(NS + "/atlas-"));

        Job job = client.batch()
                .v1()
                .jobs()
                .inNamespace(NS)
                .withName(OpenShiftNaming.jobName(command))
                .get();
        var spec = job.getSpec();
        assertEquals(0, spec.getBackoffLimit());
        assertEquals(60L, spec.getActiveDeadlineSeconds());
        var pod = spec.getTemplate().getSpec();
        var container = pod.getContainers().getFirst();
        assertEquals("busybox:1.36", container.getImage());
        assertFalse(pod.getAutomountServiceAccountToken());
        assertTrue(pod.getSecurityContext().getRunAsNonRoot());
        assertTrue(container.getSecurityContext().getReadOnlyRootFilesystem());
        assertEquals(
                List.of("ALL"), container.getSecurityContext().getCapabilities().getDrop());
        assertEquals("none", spec.getTemplate().getMetadata().getLabels().get(OpenShiftNaming.NETWORK));
        assertEquals(OpenShiftTarget.DEFAULT_JOB_TTL_SECONDS, spec.getTtlSecondsAfterFinished());
        var resources = container.getResources();
        assertEquals(resources.getRequests(), resources.getLimits());
        assertEquals("256Mi", resources.getLimits().get("ephemeral-storage").toString());
        assertEquals(
                "64Mi", pod.getVolumes().getFirst().getEmptyDir().getSizeLimit().toString());
        assertEquals(
                Map.of("GREETING", "hi", "WHO", "atlas"),
                container.getEnv().stream()
                        .filter(e -> !e.getName().startsWith("ATLAS_"))
                        .collect(java.util.stream.Collectors.toMap(e -> e.getName(), e -> e.getValue())));

        var again = adapter.submit(command); // redelivery: no second Job
        assertEquals(Disposition.ACKNOWLEDGED, again.disposition());
        assertEquals(first.nativeId(), again.nativeId());
        assertTrue(again.evidenceRef().contains("adopted"));
        assertEquals(
                1, client.batch().v1().jobs().inNamespace(NS).list().getItems().size());
    }

    @Test
    void aJobOfTheSameNameFromAnotherAttemptIsNeverAdopted() throws IOException {
        var command = command("hello", Map.of());
        adapter.submit(command);
        var impostor = request("hello", Map.of());
        impostor.put("attemptId", command.attemptId())
                .put("jobRunId", command.jobRunId())
                .put("idempotencyKey", "different-key");
        var result = adapter.submit(decode(impostor));
        assertEquals(Disposition.REJECTED, result.disposition());
        assertTrue(result.evidenceRef().startsWith("NAME_COLLISION"));
    }

    @Test
    void lookupFindsOnlyThisAttemptsJobAndNeverCreatesOne() throws IOException {
        var command = command("hello", Map.of());
        assertTrue(adapter.lookup(command).isEmpty(), "not there yet");
        assertTrue(client.batch().v1().jobs().inNamespace(NS).list().getItems().isEmpty(), "lookup created nothing");

        adapter.submit(command);
        var found = adapter.lookup(command).orElseThrow();
        assertEquals(Disposition.ACKNOWLEDGED, found.disposition());
        assertTrue(found.evidenceRef().endsWith("found by lookup"));
        assertEquals(adapter.submit(command).nativeId(), found.nativeId(), "same identity as the create");

        var impostor = request("hello", Map.of());
        impostor.put("attemptId", command.attemptId())
                .put("jobRunId", command.jobRunId())
                .put("idempotencyKey", "different-key");
        var other = adapter.lookup(decode(impostor)).orElseThrow();
        assertEquals(Disposition.REJECTED, other.disposition());
        assertTrue(other.evidenceRef().startsWith("NAME_COLLISION"));
    }

    @Test
    void lookupIsUncertainWhenTheApiFails() throws IOException {
        var command = command("hello", Map.of());
        server.expect()
                .get()
                .withPath("/apis/batch/v1/namespaces/" + NS + "/jobs/" + OpenShiftNaming.jobName(command))
                .andReturn(503, "unavailable")
                .always();
        var result = adapter.lookup(command).orElseThrow();
        assertEquals(Disposition.UNCERTAIN, result.disposition());
        assertTrue(result.evidenceRef().startsWith("LOOKUP_FAILED"));
        assertFalse(result.lookupUnsupported());
    }

    @Test
    void finishedJobsOutliveAnAgentOutageByTheConfiguredTtl() throws IOException {
        var dayLong = new OpenShiftTarget("kind-atlas-agents", 1, NS, Set.of("local"), Set.of(), null, 2 * 86_400);
        var job = JobSpecFactory.build(
                command("hello", Map.of()), CATALOG.find("hello").orElseThrow(), dayLong);
        assertEquals(2 * 86_400, job.getSpec().getTtlSecondsAfterFinished());
        assertNull(job.getSpec().getTemplate().getSpec().getSecurityContext().getRunAsUser()); // OpenShift assigns it
        assertThrows(
                IllegalArgumentException.class, // would lose outcomes
                () -> new OpenShiftTarget("t", 1, NS, Set.of("local"), Set.of(), null, 60));
        assertThrows(
                IllegalArgumentException.class,
                () -> new OpenShiftTarget("t", 1, NS, Set.of("local"), Set.of(), null, 30 * 86_400));
        assertThrows(
                IllegalArgumentException.class, // root
                () -> new OpenShiftTarget("t", 1, NS, Set.of("local"), Set.of(), 0L, null));
    }

    // ------------------------------------------------------------------ observe

    @Test
    void mapsPendingRunningAndTerminalStates() throws IOException {
        var command = command("hello", Map.of());
        String id = adapter.submit(command).nativeId();
        assertEquals(Status.NO_CHANGE, observe(command, id, false).status()); // no pod yet

        addPod(
                command,
                new ContainerStateBuilder().withNewRunning().endRunning().build());
        assertEquals(Status.RUNNING, observe(command, id, false).status());

        setConditions(command, "Complete", null);
        var done = observe(command, id, false);
        assertEquals(Status.SUCCEEDED, done.status());
        assertTrue(done.evidenceRef().contains("exit=0"));
    }

    @Test
    void failedJobsReportExitCodeAndDeadlineIsTimedOut() throws IOException {
        var failing = command("hello", Map.of());
        String failingId = adapter.submit(failing).nativeId();
        addPod(
                failing,
                new ContainerStateBuilder()
                        .withNewTerminated()
                        .withExitCode(3)
                        .endTerminated()
                        .build());
        setConditions(failing, "Failed", "BackoffLimitExceeded");
        var failed = observe(failing, failingId, false);
        assertEquals(Status.FAILED, failed.status());
        assertTrue(failed.evidenceRef().contains("exit=3"), failed.evidenceRef());

        var slow = command("hello", Map.of());
        String slowId = adapter.submit(slow).nativeId();
        setConditions(slow, "Failed", "DeadlineExceeded");
        assertEquals(Status.TIMED_OUT, observe(slow, slowId, false).status());
    }

    @Test
    void imageErrorsFailPermanentlyOrAfterTheGracePeriodAndFreeTheSlot() throws IOException {
        var never = command("report", Map.of());
        String neverId = adapter.submit(never).nativeId();
        addPod(
                never,
                new ContainerStateBuilder()
                        .withNewWaiting()
                        .withReason("ErrImageNeverPull")
                        .endWaiting()
                        .build());
        assertEquals(Status.FAILED, observe(never, neverId, false).status());
        assertNull(client.batch()
                .v1()
                .jobs()
                .inNamespace(NS)
                .withName(OpenShiftNaming.jobName(never))
                .get());

        var backoff = command("hello", Map.of());
        String backoffId = adapter.submit(backoff).nativeId();
        addPod(
                backoff,
                new ContainerStateBuilder()
                        .withNewWaiting()
                        .withReason("ImagePullBackOff")
                        .endWaiting()
                        .build());
        assertEquals(Status.NO_CHANGE, observe(backoff, backoffId, false).status()); // created "now"
        var later = new OpenShiftJobAdapter(
                client,
                TARGET,
                CATALOG,
                Duration.ofSeconds(120),
                Clock.fixed(Instant.now().plusSeconds(121), ZoneOffset.UTC));
        assertEquals(
                Status.FAILED,
                later.observe(backoff, backoffId, "SUBMITTED", false).status());
    }

    /** SCC / PodSecurity / LimitRange refusals never produce a pod: fail now, not at the deadline. */
    @Test
    void aRefusedPodFailsAtOnceWithTheReasonAndFreesTheSlot() throws IOException {
        var command = command("hello", Map.of());
        String id = adapter.submit(command).nativeId();
        addFailedCreate(
                command,
                "Error creating: pods \"x\" is forbidden: unable to validate against any security"
                        + " context constraint: [spec.containers[0].securityContext.runAsUser: Invalid value: 65534]");
        var result = observe(command, id, false);
        assertEquals(Status.FAILED, result.status());
        assertEquals("Failed/PodForbidden", result.nativeStatus());
        assertTrue(result.evidenceRef().contains("security context constraint"), result.evidenceRef());
        assertNull(client.batch()
                .v1()
                .jobs()
                .inNamespace(NS)
                .withName(OpenShiftNaming.jobName(command))
                .get());
    }

    @Test
    void anAdmissionWebhookDenialFailsAtOnce() throws IOException {
        var command = command("hello", Map.of());
        String id = adapter.submit(command).nativeId();
        addFailedCreate(
                command,
                "Error creating: admission webhook \"policy.example.com\" denied the request:"
                        + " images must come from the approved registry");
        var result = observe(command, id, false);
        assertEquals(Status.FAILED, result.status());
        assertTrue(result.evidenceRef().contains("approved registry"), result.evidenceRef());
    }

    /** Quota frees up on its own: keep waiting (the deadline still bounds it), but say why. */
    @Test
    void aPodWaitingForQuotaKeepsWaitingAndSaysWhy() throws IOException {
        var command = command("hello", Map.of());
        String id = adapter.submit(command).nativeId();
        addFailedCreate(
                command,
                "Error creating: pods \"x\" is forbidden: exceeded quota: compute,"
                        + " requested: limits.cpu=500m, used: limits.cpu=2, limited: limits.cpu=2");
        var waiting = observe(command, id, false);
        assertEquals(Status.NO_CHANGE, waiting.status());
        assertTrue(waiting.evidenceRef().contains("waiting for quota"), waiting.evidenceRef());

        setConditions(command, "Failed", "DeadlineExceeded");
        var timedOut = observe(command, id, false);
        assertEquals(Status.TIMED_OUT, timedOut.status());
        assertTrue(timedOut.evidenceRef().contains("pod never created: "), timedOut.evidenceRef());
    }

    @Test
    void eventsOfAnotherJobOrAnEarlierJobOfTheSameNameAreIgnored() throws IOException {
        var command = command("hello", Map.of());
        String id = adapter.submit(command).nativeId();
        String name = OpenShiftNaming.jobName(command);
        serveEvents(
                name,
                new EventBuilder()
                        .withNewMetadata()
                        .withName("stale")
                        .withNamespace(NS)
                        .endMetadata()
                        .withNewInvolvedObject()
                        .withKind("Job")
                        .withName(name)
                        .withNamespace(NS)
                        .withUid("uid-of-a-deleted-job")
                        .endInvolvedObject()
                        .withReason("FailedCreate")
                        .withMessage("pods is forbidden: whatever")
                        .build(),
                new EventBuilder()
                        .withNewMetadata()
                        .withName("pod-event")
                        .withNamespace(NS)
                        .endMetadata()
                        .withNewInvolvedObject()
                        .withKind("Pod")
                        .withName(name)
                        .withNamespace(NS)
                        .endInvolvedObject()
                        .withReason("FailedCreate")
                        .withMessage("pods is forbidden: whatever")
                        .build());
        assertEquals(Status.NO_CHANGE, observe(command, id, false).status());
    }

    @Test
    void evictionAndOomAreNamedInTheEvidence() throws IOException {
        var oom = command("hello", Map.of());
        String oomId = adapter.submit(oom).nativeId();
        addPod(
                oom,
                new ContainerStateBuilder()
                        .withNewTerminated()
                        .withExitCode(137)
                        .withReason("OOMKilled")
                        .endTerminated()
                        .build());
        setConditions(oom, "Failed", "BackoffLimitExceeded");
        assertTrue(observe(oom, oomId, false).evidenceRef().contains("exit=137 terminated=OOMKilled"));

        var evicted = command("hello", Map.of());
        String evictedId = adapter.submit(evicted).nativeId();
        String job = OpenShiftNaming.jobName(evicted);
        client.pods()
                .inNamespace(NS)
                .resource(new PodBuilder()
                        .withNewMetadata()
                        .withName(job + "-evict")
                        .withNamespace(NS)
                        .addToLabels("batch.kubernetes.io/job-name", job)
                        .endMetadata()
                        .withNewStatus()
                        .withPhase("Failed")
                        .withReason("Evicted")
                        .withMessage("Pod ephemeral local storage usage exceeds the total limit of containers 256Mi.")
                        .endStatus()
                        .build())
                .create();
        setConditions(evicted, "Failed", "BackoffLimitExceeded");
        var result = observe(evicted, evictedId, false);
        assertEquals(Status.FAILED, result.status());
        assertTrue(result.evidenceRef().contains("pod-reason=Evicted"), result.evidenceRef());
    }

    @Test
    void cancelDeletesARunningJobButNeverOverridesAFinishedOne() throws IOException {
        var running = command("hello", Map.of());
        String runningId = adapter.submit(running).nativeId();
        addPod(
                running,
                new ContainerStateBuilder().withNewRunning().endRunning().build());
        assertEquals(Status.CANCELLED, observe(running, runningId, true).status());
        assertNull(client.batch()
                .v1()
                .jobs()
                .inNamespace(NS)
                .withName(OpenShiftNaming.jobName(running))
                .get());
        assertEquals(Status.CANCELLED, observe(running, runningId, true).status()); // repeat: still cancelled

        var finished = command("hello", Map.of());
        String finishedId = adapter.submit(finished).nativeId();
        setConditions(finished, "Complete", null);
        assertEquals(Status.SUCCEEDED, observe(finished, finishedId, true).status()); // race: success is the fact
    }

    @Test
    void aMissingOrReplacedJobIsUnknownNotFailed() throws IOException {
        var command = command("hello", Map.of());
        String id = adapter.submit(command).nativeId();
        String replaced = id.substring(0, id.lastIndexOf('/') + 1) + UUID.randomUUID();
        assertEquals(Status.UNKNOWN, observe(command, replaced, false).status());
        client.batch()
                .v1()
                .jobs()
                .inNamespace(NS)
                .withName(OpenShiftNaming.jobName(command))
                .delete();
        assertEquals(Status.UNKNOWN, observe(command, id, false).status());
    }

    @Test
    void healthAndEvidenceNeverCarryEnvValues() throws IOException {
        assertTrue(adapter.check().ok());
        var command = command("hello", Map.of("WHO", "secret-looking-value"));
        var receipt = adapter.submit(command);
        assertFalse(receipt.evidenceRef().contains("secret-looking-value"));
        assertFalse(observe(command, receipt.nativeId(), false).evidenceRef().contains("secret-looking-value"));
    }

    // ------------------------------------------------------------------ helpers

    private io.atlas.platform.contracts.NativeObservationAdapter.Result observe(
            ExecutionCommand c, String id, boolean cancel) {
        return adapter.observe(c, id, "SUBMITTED", cancel);
    }

    private void addPod(ExecutionCommand command, io.fabric8.kubernetes.api.model.ContainerState state) {
        String job = OpenShiftNaming.jobName(command);
        Pod pod = new PodBuilder()
                .withNewMetadata()
                .withName(job + "-abcde")
                .withNamespace(NS)
                .addToLabels("batch.kubernetes.io/job-name", job)
                .endMetadata()
                .withNewStatus()
                .withContainerStatuses(new ContainerStatusBuilder()
                        .withName("job")
                        .withState(state)
                        .build())
                .endStatus()
                .build();
        client.pods().inNamespace(NS).resource(pod).createOr(existing -> existing.update());
    }

    private void addFailedCreate(ExecutionCommand command, String message) {
        Job job = client.batch()
                .v1()
                .jobs()
                .inNamespace(NS)
                .withName(OpenShiftNaming.jobName(command))
                .get();
        serveEvents(
                job.getMetadata().getName(),
                new EventBuilder()
                        .withNewMetadata()
                        .withName(job.getMetadata().getName() + ".failedcreate")
                        .withNamespace(NS)
                        .endMetadata()
                        .withNewInvolvedObject()
                        .withKind("Job")
                        .withName(job.getMetadata().getName())
                        .withNamespace(NS)
                        .withUid(job.getMetadata().getUid())
                        .endInvolvedObject()
                        .withReason("FailedCreate")
                        .withType("Warning")
                        .withMessage(message)
                        .withLastTimestamp(Instant.now().toString())
                        .build());
    }

    /**
     * The CRUD mock indexes only metadata fields, so it cannot answer the {@code involvedObject.name} field
     * selector the real API server supports: answer exactly that query (which also pins the selector used).
     */
    private void serveEvents(String jobName, io.fabric8.kubernetes.api.model.Event... events) {
        server.expect()
                .get()
                .withPath("/api/v1/namespaces/" + NS + "/events?fieldSelector=involvedObject.name%3D" + jobName)
                .andReturn(200, new EventListBuilder().withItems(events).build())
                .always();
    }

    private void setConditions(ExecutionCommand command, String type, String reason) {
        Job job = client.batch()
                .v1()
                .jobs()
                .inNamespace(NS)
                .withName(OpenShiftNaming.jobName(command))
                .get();
        job.setStatus(new JobStatusBuilder()
                .withConditions(new JobConditionBuilder()
                        .withType(type)
                        .withStatus("True")
                        .withReason(reason)
                        .build())
                .build());
        client.batch().v1().jobs().inNamespace(NS).resource(job).updateStatus();
    }

    static ObjectNode request(String definition, Map<String, String> env) throws IOException {
        var mapper = ContractJson.mapper();
        try (var in = OpenShiftJobAdapterTest.class.getResourceAsStream("/fixtures/execution-requested.v1.json")) {
            var node = (ObjectNode) mapper.readTree(in);
            String run = UUID.randomUUID().toString();
            node.put("connectorType", "OPENSHIFT")
                    .put("jobType", ROUTE.jobType())
                    .put("tenantId", "local")
                    .put("targetRef", TARGET.targetRef())
                    .put("targetVersion", 1)
                    .put("jobRunId", run)
                    .put("attemptId", UUID.randomUUID().toString())
                    .put("idempotencyKey", "local:" + run + ":1");
            var parameters = node.putObject("parameters").put("definition", definition);
            if (!env.isEmpty()) {
                var e = parameters.putObject("env");
                env.forEach(e::put);
            }
            node.putObject("route").put("workerId", ROUTE.workerId()).put("routeVersion", 1);
            return node;
        }
    }

    static ExecutionCommand decode(ObjectNode node) throws IOException {
        var command = ContractJson.mapper().treeToValue(node, ExecutionCommand.class);
        command.validate(ROUTE, command.key());
        return command;
    }

    static ExecutionCommand command(String definition, Map<String, String> env) throws IOException {
        return decode(request(definition, env));
    }

    static void assertReason(String reason, org.junit.jupiter.api.function.Executable call) {
        assertEquals(reason, assertThrows(IllegalArgumentException.class, call).getMessage());
    }
}
