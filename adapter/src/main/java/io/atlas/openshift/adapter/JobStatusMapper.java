package io.atlas.openshift.adapter;

import io.atlas.platform.contracts.NativeObservationAdapter.Status;
import io.fabric8.kubernetes.api.model.ContainerStatus;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.batch.v1.Job;
import io.fabric8.kubernetes.api.model.batch.v1.JobCondition;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Pure mapping of a Job and its pods to a UCS status (no API calls; unit-tested without a cluster).
 * Terminal Job conditions win; then pod-level facts: permanent image/config errors fail at once,
 * pull back-off fails after a grace period, a running container is RUNNING, anything else NO_CHANGE.
 */
public final class JobStatusMapper {
    static final Set<String> PERMANENT_WAITING =
            Set.of("InvalidImageName", "ErrImageNeverPull", "CreateContainerConfigError", "CreateContainerError");
    static final Set<String> PULL_WAITING = Set.of("ErrImagePull", "ImagePullBackOff");

    public record Mapped(Status status, String nativeStatus, String evidence, boolean deleteJob) {}

    private JobStatusMapper() {}

    public static Mapped map(Job job, List<Pod> pods, Instant now, Duration pullGrace) {
        String ref = "job/" + job.getMetadata().getNamespace() + "/"
                + job.getMetadata().getName();
        Optional<ContainerStatus> container = pods.stream()
                .max(Comparator.comparing(p -> String.valueOf(p.getMetadata().getCreationTimestamp())))
                .flatMap(p -> p.getStatus() == null || p.getStatus().getContainerStatuses() == null
                        ? Optional.empty()
                        : p.getStatus().getContainerStatuses().stream().findFirst());
        String podName = pods.isEmpty() ? "-" : pods.getLast().getMetadata().getName();

        if (condition(job, "Complete")) {
            return new Mapped(Status.SUCCEEDED, "Complete", ref + " exit=0" + duration(job), false);
        }
        Optional<JobCondition> failed =
                job.getStatus() == null || job.getStatus().getConditions() == null
                        ? Optional.empty()
                        : job.getStatus().getConditions().stream()
                                .filter(c -> "Failed".equals(c.getType()) && "True".equals(c.getStatus()))
                                .findFirst();
        if (failed.isPresent()) {
            String reason = String.valueOf(failed.get().getReason());
            if ("DeadlineExceeded".equals(reason)) {
                return new Mapped(Status.TIMED_OUT, "Failed/DeadlineExceeded", ref + " deadline exceeded", false);
            }
            return new Mapped(Status.FAILED, "Failed/" + reason, ref + exit(container) + " reason=" + reason, false);
        }

        if (container.isPresent() && container.get().getState() != null) {
            var state = container.get().getState();
            if (state.getWaiting() != null) {
                String reason = String.valueOf(state.getWaiting().getReason());
                if (PERMANENT_WAITING.contains(reason)) {
                    return new Mapped(Status.FAILED, "Waiting/" + reason, ref + " pod=" + podName + " " + reason, true);
                }
                if (PULL_WAITING.contains(reason) && age(job, now).compareTo(pullGrace) >= 0) {
                    return new Mapped(
                            Status.FAILED,
                            "Waiting/" + reason,
                            ref + " pod=" + podName + " " + reason + " for "
                                    + age(job, now).toSeconds() + "s",
                            true);
                }
                return new Mapped(Status.NO_CHANGE, "Waiting/" + reason, ref, false);
            }
            if (state.getRunning() != null || state.getTerminated() != null) {
                return new Mapped(Status.RUNNING, "Running", ref + " pod=" + podName, false);
            }
        }
        return new Mapped(Status.NO_CHANGE, "Pending", ref, false);
    }

    private static boolean condition(Job job, String type) {
        return job.getStatus() != null
                && job.getStatus().getConditions() != null
                && job.getStatus().getConditions().stream()
                        .anyMatch(c -> type.equals(c.getType()) && "True".equals(c.getStatus()));
    }

    private static String exit(Optional<ContainerStatus> container) {
        return container
                .map(ContainerStatus::getState)
                .map(s -> s.getTerminated() == null
                        ? ""
                        : " exit=" + s.getTerminated().getExitCode())
                .orElse("");
    }

    private static String duration(Job job) {
        if (job.getStatus().getStartTime() == null || job.getStatus().getCompletionTime() == null) {
            return "";
        }
        return " durationMs="
                + Duration.between(
                                Instant.parse(job.getStatus().getStartTime()),
                                Instant.parse(job.getStatus().getCompletionTime()))
                        .toMillis();
    }

    private static Duration age(Job job, Instant now) {
        String created = job.getMetadata().getCreationTimestamp();
        return created == null ? Duration.ZERO : Duration.between(Instant.parse(created), now);
    }
}
