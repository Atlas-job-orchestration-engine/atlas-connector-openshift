package io.atlas.platform.contracts;

/**
 * A well-formed command for this worker's route that the worker will not run (unknown definition,
 * env not allowed, tenant not served...). Unlike an envelope error, its identity can be trusted, so
 * the runtime answers Atlas with a {@code SUBMISSION_REJECTED} / {@code FAILED} observation carrying
 * {@link #getMessage()} as the reason instead of quarantining it silently.
 */
public final class CommandRejectedException extends IllegalArgumentException {
    public CommandRejectedException(String reason) {
        super(reason);
    }
}
