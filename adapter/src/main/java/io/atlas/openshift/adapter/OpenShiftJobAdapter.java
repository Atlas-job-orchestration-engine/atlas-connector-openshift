package io.atlas.openshift.adapter;

import io.atlas.openshift.adapter.JobStatusMapper.Mapped;
import io.atlas.platform.containerjobs.CatalogAdmission;
import io.atlas.platform.containerjobs.ContainerJobCatalog;
import io.atlas.platform.containerjobs.ContainerJobDefinition;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.NativeExecutionAdapter;
import io.atlas.platform.contracts.NativeHealthProbe;
import io.atlas.platform.contracts.NativeObservationAdapter;
import io.fabric8.kubernetes.api.model.DeletionPropagation;
import io.fabric8.kubernetes.api.model.batch.v1.Job;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;

/**
 * Developer A (submit) and Developer B (observe, cancel) ports for Kubernetes / OpenShift Jobs in
 * one namespace. Never retries a create blindly: on an ambiguous error it looks the Job up by its
 * deterministic name and reports UNCERTAIN unless it finds this very attempt.
 */
public final class OpenShiftJobAdapter implements NativeExecutionAdapter, NativeObservationAdapter, NativeHealthProbe {
    public static final String SOURCE = "KUBERNETES_API";
    private final KubernetesClient client;
    private final OpenShiftTarget target;
    private final CatalogAdmission admission;
    private final Duration pullGrace;
    private final Clock clock;

    public OpenShiftJobAdapter(
            KubernetesClient client,
            OpenShiftTarget target,
            ContainerJobCatalog catalog,
            Duration pullGrace,
            Clock clock) {
        this.client = client;
        this.target = target;
        this.admission = new CatalogAdmission(target.scope(), catalog);
        this.pullGrace = pullGrace;
        this.clock = clock;
    }

    @Override
    public String evidenceSource() {
        return SOURCE;
    }

    // ------------------------------------------------------------------ submit (Developer A)

    @Override
    public Submission submit(ExecutionCommand command) {
        ContainerJobDefinition definition;
        try {
            definition = admission.definitionOf(command);
        } catch (IllegalArgumentException invalid) {
            return new Submission(Disposition.REJECTED, null, null, "INVALID_DEFINITION " + invalid.getMessage());
        }
        Job job = JobSpecFactory.build(command, definition, target);
        try {
            Job created = client.batch()
                    .v1()
                    .jobs()
                    .inNamespace(target.namespace())
                    .resource(job)
                    .create();
            return acknowledged(created, "created");
        } catch (KubernetesClientException error) {
            return switch (error.getCode()) {
                case 409 -> adopt(command, "already exists");
                case 403 -> new Submission(Disposition.REJECTED, null, null, "FORBIDDEN " + brief(error));
                case 400, 422 -> new Submission(Disposition.REJECTED, null, null, "INVALID_JOB " + brief(error));
                case 404 ->
                    new Submission(Disposition.REJECTED, null, null, "NAMESPACE_NOT_FOUND " + target.namespace());
                default -> adopt(command, "after error " + error.getCode()); // timeout, 5xx: did the create land?
            };
        }
    }

    /** Looks the Job up by its deterministic name; it counts only if it carries this attempt's key. */
    private Submission adopt(ExecutionCommand command, String why) {
        try {
            Job existing = client.batch()
                    .v1()
                    .jobs()
                    .inNamespace(target.namespace())
                    .withName(OpenShiftNaming.jobName(command))
                    .get();
            if (existing != null
                    && Objects.equals(
                            command.idempotencyKey(),
                            existing.getMetadata().getAnnotations().get(OpenShiftNaming.IDEMPOTENCY))) {
                return acknowledged(existing, "adopted, " + why);
            }
            if (existing != null) {
                return new Submission(
                        Disposition.REJECTED,
                        null,
                        null,
                        "NAME_COLLISION " + existing.getMetadata().getName());
            }
            return new Submission(
                    Disposition.UNCERTAIN, null, null, "SUBMIT_OUTCOME_UNKNOWN " + why + ", job not found");
        } catch (KubernetesClientException lookupFailed) {
            return new Submission(
                    Disposition.UNCERTAIN, null, null, "SUBMIT_OUTCOME_UNKNOWN " + why + ", lookup failed");
        }
    }

    private Submission acknowledged(Job job, String how) {
        var meta = job.getMetadata();
        String nativeId = OpenShiftNaming.nativeId(meta.getNamespace(), meta.getName(), meta.getUid());
        return new Submission(
                Disposition.ACKNOWLEDGED,
                nativeId,
                "Created",
                "job/" + meta.getNamespace() + "/" + meta.getName() + " uid=" + meta.getUid() + " " + how);
    }

    // ------------------------------------------------------------------ observe + cancel (Developer B)

    @Override
    public Result observe(ExecutionCommand command, String nativeId, String lastStatus, boolean cancelRequested) {
        String[] id = OpenShiftNaming.parse(nativeId);
        Job job;
        try {
            job = client.batch().v1().jobs().inNamespace(id[0]).withName(id[1]).get();
        } catch (KubernetesClientException unavailable) {
            return new Result(Status.NO_CHANGE, "Unavailable", "API unavailable " + brief(unavailable));
        }
        if (job == null || !id[2].equals(job.getMetadata().getUid())) {
            return cancelRequested
                    ? new Result(Status.CANCELLED, "Deleted", "job/" + id[0] + "/" + id[1] + " gone after cancel")
                    : new Result(Status.UNKNOWN, "NotFound", "job/" + id[0] + "/" + id[1] + " missing or replaced");
        }
        var pods = client.pods()
                .inNamespace(id[0])
                .withLabel("batch.kubernetes.io/job-name", id[1])
                .list()
                .getItems();
        Mapped mapped = JobStatusMapper.map(job, pods, clock.instant(), pullGrace);

        boolean terminal = mapped.status() != Status.RUNNING && mapped.status() != Status.NO_CHANGE;
        if (cancelRequested && !terminal) {
            delete(id);
            return new Result(Status.CANCELLED, "Deleted", "job/" + id[0] + "/" + id[1] + " deleted on cancel");
        }
        if (mapped.deleteJob()) {
            delete(id); // stuck on a permanent error: free the slot, the outcome is already decided
        }
        return new Result(mapped.status(), mapped.nativeStatus(), mapped.evidence());
    }

    private void delete(String[] id) {
        client.batch()
                .v1()
                .jobs()
                .inNamespace(id[0])
                .withName(id[1])
                .withPropagationPolicy(DeletionPropagation.BACKGROUND)
                .delete();
    }

    // ------------------------------------------------------------------ health

    @Override
    public Health check() {
        try {
            client.batch()
                    .v1()
                    .jobs()
                    .inNamespace(target.namespace())
                    .list(new io.fabric8.kubernetes.api.model.ListOptionsBuilder()
                            .withLimit(1L)
                            .build());
            return new Health(true, "jobs in " + target.namespace() + " readable");
        } catch (KubernetesClientException error) {
            return new Health(false, "kubernetes api: " + brief(error));
        }
    }

    private static String brief(KubernetesClientException error) {
        String message = error.getStatus() != null && error.getStatus().getReason() != null
                ? error.getStatus().getReason()
                : error.getClass().getSimpleName();
        return "code=" + error.getCode() + " " + message;
    }
}
