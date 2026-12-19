package io.atlas.openshift.adapter;

import io.atlas.platform.containerjobs.CatalogAdmission;
import io.atlas.platform.containerjobs.ContainerJobDefinition;
import io.atlas.platform.contracts.ExecutionCommand;
import io.fabric8.kubernetes.api.model.EnvVar;
import io.fabric8.kubernetes.api.model.Quantity;
import io.fabric8.kubernetes.api.model.batch.v1.Job;
import io.fabric8.kubernetes.api.model.batch.v1.JobBuilder;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Builds the Kubernetes Job for one attempt from its registered definition. Hardened by default:
 * non-root, no privilege escalation, all capabilities dropped, read-only root filesystem with a
 * writable /tmp, no service-account token, requests = limits (cpu, memory and ephemeral storage),
 * no native retries (Atlas owns retries: backoffLimit 0), a deadline, and a TTL as a clean-up backstop.
 */
public final class JobSpecFactory {
    /** Size of the writable /tmp emptyDir. */
    static final String TMP_SIZE = "64Mi";
    /**
     * Ephemeral storage for the whole pod: /tmp, the container's writable layer (tiny: the root filesystem
     * is read-only) and its logs (kubelet rotates them at ~50Mi by default). Bounded so one job cannot fill
     * a node's disk and get other pods evicted; a job that exceeds it is evicted, reported as such.
     */
    static final String EPHEMERAL_STORAGE = "256Mi";

    private JobSpecFactory() {}

    public static Job build(ExecutionCommand command, ContainerJobDefinition definition, OpenShiftTarget target) {
        List<EnvVar> vars = new ArrayList<>();
        CatalogAdmission.environment(command, definition).forEach((k, v) -> vars.add(new EnvVar(k, v, null)));

        Map<String, Quantity> resources = Map.of(
                "cpu", new Quantity(definition.cpu()),
                "memory", new Quantity(definition.memory()),
                "ephemeral-storage", new Quantity(EPHEMERAL_STORAGE));
        String hash = OpenShiftNaming.attemptHash(command);
        // spotless:off  (the indentation mirrors the YAML nesting; a formatter would flatten it)
        return new JobBuilder()
                .withNewMetadata()
                    .withName(OpenShiftNaming.jobName(command))
                    .withNamespace(target.namespace())
                    .addToLabels(OpenShiftNaming.MANAGED_BY, OpenShiftNaming.AGENT)
                    .addToLabels(OpenShiftNaming.ATTEMPT_HASH, hash)
                    .addToLabels(OpenShiftNaming.DEFINITION, definition.name())
                    .addToAnnotations(OpenShiftNaming.TENANT, command.tenantId())
                    .addToAnnotations(OpenShiftNaming.JOB_RUN, command.jobRunId())
                    .addToAnnotations(OpenShiftNaming.ATTEMPT, command.attemptId())
                    .addToAnnotations(OpenShiftNaming.IDEMPOTENCY, command.idempotencyKey())
                    .addToAnnotations(OpenShiftNaming.TARGET, target.targetRef() + ":" + target.targetVersion())
                .endMetadata()
                .withNewSpec()
                    .withBackoffLimit(0)
                    .withActiveDeadlineSeconds((long) definition.deadlineSeconds())
                    .withTtlSecondsAfterFinished(target.jobTtlSeconds())
                    .withNewTemplate()
                        .withNewMetadata()
                            .addToLabels(OpenShiftNaming.MANAGED_BY, OpenShiftNaming.AGENT)
                            .addToLabels(OpenShiftNaming.ATTEMPT_HASH, hash)
                            // NetworkPolicy atlas-jobs-no-network isolates every pod not labelled egress
                            .addToLabels(OpenShiftNaming.NETWORK, definition.network() ? "egress" : "none")
                        .endMetadata()
                        .withNewSpec()
                            .withRestartPolicy("Never")
                            .withAutomountServiceAccountToken(false)
                            .withEnableServiceLinks(false)
                            .withNewSecurityContext()
                                .withRunAsNonRoot(true)
                                .withRunAsUser(target.runAsUser())
                                .withNewSeccompProfile().withType("RuntimeDefault").endSeccompProfile()
                            .endSecurityContext()
                            .addNewContainer()
                                .withName("job")
                                .withImage(definition.image())
                                .withImagePullPolicy(definition.pullPolicy())
                                .withCommand(definition.command().isEmpty() ? null : definition.command())
                                .withEnv(vars)
                                .withNewResources().withRequests(resources).withLimits(resources).endResources()
                                .withNewSecurityContext()
                                    .withAllowPrivilegeEscalation(false)
                                    .withReadOnlyRootFilesystem(true)
                                    .withNewCapabilities().withDrop("ALL").endCapabilities()
                                .endSecurityContext()
                                .addNewVolumeMount().withName("tmp").withMountPath("/tmp").endVolumeMount()
                            .endContainer()
                            .addNewVolume()
                                .withName("tmp")
                                .withNewEmptyDir().withSizeLimit(new Quantity(TMP_SIZE)).endEmptyDir()
                            .endVolume()
                        .endSpec()
                    .endTemplate()
                .endSpec()
                .build();
        // spotless:on
    }
}
