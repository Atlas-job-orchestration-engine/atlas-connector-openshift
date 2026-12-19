package io.atlas.openshift.adapter;

import io.atlas.platform.contracts.NativeObservationAdapter.Status;
import io.fabric8.kubernetes.api.model.ContainerStatus;
import io.fabric8.kubernetes.api.model.Event;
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
 * Pure mapping of a Job, its pods and its events to a UCS status (no API calls; unit-tested without a
 * cluster). Terminal Job conditions win; then pod-level facts: permanent image/config errors fail at once,
 * pull back-off fails after a grace period, a running container is RUNNING. With no pod at all, the Job
 * controller's {@code FailedCreate} events tell a refused pod (SCC, PodSecurity, LimitRange: permanent,
 * fails at once) from one waiting for quota (temporary); anything else is NO_CHANGE.
 */
public final class JobStatusMapper {
    static final Set<String> PERMANENT_WAITING =
            Set.of("InvalidImageName", "ErrImageNeverPull", "CreateContainerConfigError", "CreateContainerError");
    static final Set<String> PULL_WAITING = Set.of("ErrImagePull", "ImagePullBackOff");
    /** Event the Job controller records when the API server refuses its pod. */
    static final String FAILED_CREATE = "FailedCreate";
    /** Evidence carries at most this much of an API server message. */
    static final int MAX_MESSAGE = 300;

    public record Mapped(Status status, String nativeStatus, String evidence, boolean deleteJob) {}

    private JobStatusMapper() {}

    public static Mapped map(Job job, List<Pod> pods, Instant now, Duration pullGrace) {
        return map(job, pods, List.of(), now, pullGrace);
    }

    public static Mapped map(Job job, List<Pod> pods, List<Event> events, Instant now, Duration pullGrace) {
        String ref = "job/" + job.getMetadata().getNamespace() + "/"
                + job.getMetadata().getName();
        Optional<Pod> latest = pods.stream()
                .max(Comparator.comparing(p -> String.valueOf(p.getMetadata().getCreationTimestamp())));
        Optional<ContainerStatus> container =
                latest.flatMap(p -> p.getStatus() == null || p.getStatus().getContainerStatuses() == null
                        ? Optional.empty()
                        : p.getStatus().getContainerStatuses().stream().findFirst());
        String podName = latest.map(p -> p.getMetadata().getName()).orElse("-");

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
                return new Mapped(
                        Status.TIMED_OUT,
                        "Failed/DeadlineExceeded",
                        ref + " deadline exceeded" + refused(events),
                        false);
            }
            return new Mapped(
                    Status.FAILED,
                    "Failed/" + reason,
                    ref + exit(container) + " reason=" + reason + podReason(latest),
                    false);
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

        if (pods.isEmpty()) {
            Optional<Event> refusal = lastFailedCreate(events);
            if (refusal.isPresent()) {
                String message = message(refusal.get());
                if (message.contains("exceeded quota")) {
                    // Temporary: the Job controller retries when quota frees up; the deadline still bounds it.
                    return new Mapped(
                            Status.NO_CHANGE,
                            "Pending/" + FAILED_CREATE,
                            ref + " waiting for quota: " + message,
                            false);
                }
                // SCC, PodSecurity, LimitRange, "failed quota: must specify ..." and admission webhooks
                // refuse every retry the same way: fail now instead of at the deadline.
                if (message.contains("forbidden") || message.contains("denied the request")) {
                    return new Mapped(Status.FAILED, "Failed/PodForbidden", ref + " pod refused: " + message, true);
                }
            }
        }
        return new Mapped(Status.NO_CHANGE, "Pending", ref, false);
    }

    private static Optional<Event> lastFailedCreate(List<Event> events) {
        return events.stream()
                .filter(e -> FAILED_CREATE.equals(e.getReason()))
                .max(Comparator.comparing(JobStatusMapper::eventTime));
    }

    /** On a timed-out Job that never got a pod, say why (e.g. quota that never freed up). */
    private static String refused(List<Event> events) {
        return lastFailedCreate(events)
                .map(e -> ", pod never created: " + message(e))
                .orElse("");
    }

    private static String eventTime(Event event) {
        for (String time : new String[] {event.getLastTimestamp(), event.getFirstTimestamp()}) {
            if (time != null) {
                return time;
            }
        }
        return event.getEventTime() == null
                ? ""
                : String.valueOf(event.getEventTime().getTime());
    }

    private static String message(Event event) {
        String message = event.getMessage() == null
                ? ""
                : event.getMessage().replaceAll("\\s+", " ").trim();
        return message.length() <= MAX_MESSAGE ? message : message.substring(0, MAX_MESSAGE) + "...";
    }

    private static boolean condition(Job job, String type) {
        return job.getStatus() != null
                && job.getStatus().getConditions() != null
                && job.getStatus().getConditions().stream()
                        .anyMatch(c -> type.equals(c.getType()) && "True".equals(c.getStatus()));
    }

    /** {@code exit=137 terminated=OOMKilled}, or empty if the container never terminated. */
    private static String exit(Optional<ContainerStatus> container) {
        var terminated = container
                .map(ContainerStatus::getState)
                .map(s -> s.getTerminated())
                .orElse(null);
        if (terminated == null) {
            return "";
        }
        String reason = terminated.getReason();
        boolean telling = reason != null && !"Error".equals(reason); // "Error" just repeats a non-zero exit
        return " exit=" + terminated.getExitCode() + (telling ? " terminated=" + reason : "");
    }

    /** {@code pod-reason=Evicted}: the kubelet's reason when it, not the workload, ended the pod. */
    private static String podReason(Optional<Pod> pod) {
        return pod.map(Pod::getStatus)
                .map(s -> s.getReason() == null ? "" : " pod-reason=" + s.getReason())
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
