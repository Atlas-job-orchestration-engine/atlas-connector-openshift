package io.atlas.platform.contracts;

import java.util.Locale;
import java.util.regex.Pattern;

/**
 * One deployable worker's immutable route: which connector and job type it serves and the
 * topic pair it owns. Every connector family uses the same naming, so no connector needs
 * another connector's code to build its route.
 */
public record WorkerRoute(
        String connectorType, String workerId, String jobType, int routeVersion,
        String commandTopic, String observationTopic
) {
    private static final Pattern CONNECTOR = Pattern.compile("[A-Z][A-Z0-9_]{1,31}");
    private static final Pattern WORKER = Pattern.compile("[a-z0-9]([a-z0-9-]{0,40}[a-z0-9])?");

    public WorkerRoute {
        if (connectorType == null || !CONNECTOR.matcher(connectorType).matches()) {
            throw new IllegalArgumentException("Invalid connector type");
        }
    }

    /** Route v1 for {@code workerName} of a connector family, e.g. ("OPENSHIFT", "kind-atlas-agents", "OPENSHIFT_JOB"). */
    public static WorkerRoute of(String connectorType, String workerName, String jobType) {
        if (workerName == null || !WORKER.matcher(workerName).matches()) {
            throw new IllegalArgumentException("Invalid worker name");
        }
        String family = connectorType.toLowerCase(Locale.ROOT).replace('_', '-');
        return new WorkerRoute(connectorType, family + "-" + workerName, jobType, 1,
                "atlas.execution.command." + family + "." + workerName + ".v1",
                "atlas.execution.observed." + family + "." + workerName + ".v1");
    }

    public static WorkerRoute aws(String workerName, String jobType) {
        return of("AWS", workerName, jobType);
    }
}
