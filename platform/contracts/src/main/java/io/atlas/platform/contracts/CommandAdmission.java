package io.atlas.platform.contracts;

/**
 * Connector-specific admission of a command that already passed the shared envelope and route
 * checks: is this tenant / target / target version served here, and are the parameters valid
 * for the job type? Throw {@link CommandRejectedException} with a short reason code to refuse: the
 * runtime then reports {@code FAILED} (observation kind {@code SUBMISSION_REJECTED}) back to Atlas.
 * A plain {@link IllegalArgumentException} quarantines the record without an answer (use it only
 * when the identity itself cannot be trusted). Must not call the native platform.
 */
public interface CommandAdmission {
    void admit(ExecutionCommand command);

    /** True for simulator providers: the runtime then refuses to start unless simulator mode is explicitly on. */
    default boolean simulatorOnly() {
        return false;
    }
}
