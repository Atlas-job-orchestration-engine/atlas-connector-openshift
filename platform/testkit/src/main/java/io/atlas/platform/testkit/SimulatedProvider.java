package io.atlas.platform.testkit;

import com.fasterxml.jackson.databind.JsonNode;
import io.atlas.platform.contracts.CommandAdmission;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.NativeExecutionAdapter;
import io.atlas.platform.contracts.NativeObservationAdapter;
import java.util.Set;

/** Simulator for any connector: admission of the local simulator target, deterministic submit and observe. */
public final class SimulatedProvider implements NativeExecutionAdapter, NativeObservationAdapter, CommandAdmission {
    private static final Set<String> SCENARIOS = Set.of("succeed", "fail", "reject", "uncertain");

    @Override
    public void admit(ExecutionCommand command) {
        if (!"local".equals(command.tenantId())
                || !"mock-atlas".equals(command.applicationId())
                || !"simulator".equals(command.targetRef())
                || command.targetVersion() != 1) {
            throw new IllegalArgumentException("UNKNOWN_SIMULATOR_TARGET");
        }
        if (command.requestsExecution()) {
            JsonNode scenario = command.parameters().path("scenario");
            if (command.parameters().size() > (scenario.isMissingNode() ? 0 : 1)
                    || (!scenario.isMissingNode()
                            && (!scenario.isTextual() || !SCENARIOS.contains(scenario.asText())))) {
                throw new IllegalArgumentException("INVALID_SIMULATOR_PARAMETERS");
            }
        }
    }

    @Override
    public boolean simulatorOnly() {
        return true;
    }

    @Override
    public String evidenceSource() {
        return "SIMULATOR";
    }

    @Override
    public Submission submit(ExecutionCommand command) {
        return switch (scenario(command)) {
            case "reject" -> new Submission(Disposition.REJECTED, null, null, "SIMULATED_REJECTION");
            case "uncertain" -> new Submission(Disposition.UNCERTAIN, null, null, "SIMULATED_LOST_RESPONSE");
            default -> {
                String nativeId = "sim-"
                        + ContractJson.digest(
                                command.route().workerId() + ":" + command.key() + ":" + command.attemptId());
                yield new Submission(Disposition.ACKNOWLEDGED, nativeId, "SUBMITTED", nativeId);
            }
        };
    }

    /** The simulator's submissions always land, except "reject" (never created) and "uncertain" (cannot tell). */
    @Override
    public java.util.Optional<Submission> lookup(ExecutionCommand command) {
        return switch (scenario(command)) {
            case "uncertain" -> NativeExecutionAdapter.super.lookup(command);
            case "reject" -> java.util.Optional.empty();
            default -> {
                Submission found = submit(command);
                yield java.util.Optional.of(new Submission(
                        found.disposition(),
                        found.nativeId(),
                        found.nativeStatus(),
                        found.evidenceRef() + " found by lookup"));
            }
        };
    }

    @Override
    public Result observe(ExecutionCommand command, String nativeId, String lastStatus, boolean cancelRequested) {
        if (cancelRequested) {
            return new Result(Status.CANCELLED, "CANCELLED", nativeId);
        }
        if ("SUBMITTED".equals(lastStatus)) {
            return new Result(Status.RUNNING, "RUNNING", nativeId);
        }
        Status status = "fail".equals(scenario(command)) ? Status.FAILED : Status.SUCCEEDED;
        return new Result(status, status.name(), nativeId);
    }

    private static String scenario(ExecutionCommand command) {
        return command.parameters().path("scenario").asText("succeed");
    }
}
