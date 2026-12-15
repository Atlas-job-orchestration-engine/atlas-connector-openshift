package io.atlas.platform.contracts;

public interface NativeObservationAdapter {
    Result observe(ExecutionCommand command, String nativeId, String lastStatus, boolean cancelRequested);

    /** Evidence source recorded with this adapter's observations, e.g. KUBERNETES_API or SIMULATOR. */
    default String evidenceSource() {
        return "NATIVE_API";
    }

    /**
     * NO_CHANGE: the native state is not new (e.g. still queued, or the same status as last time);
     * the runtime publishes nothing and observes again later.
     */
    enum Status { RUNNING, SUCCEEDED, FAILED, CANCELLED, TIMED_OUT, UNKNOWN, NO_CHANGE }

    record Result(Status status, String nativeStatus, String evidenceRef) {
        public Result {
            if (status == null || evidenceRef == null || evidenceRef.isBlank()) {
                throw new IllegalArgumentException("Observation requires status and evidence");
            }
        }
    }
}
