package io.atlas.platform.contracts;

import java.util.Optional;

public interface NativeExecutionAdapter {
    /** Evidence reference of {@link #lookup} on an adapter that cannot look a submission up. */
    String LOOKUP_UNSUPPORTED = "LOOKUP_UNSUPPORTED";

    /**
     * Creates the native execution for this attempt. Must be idempotent per attempt (same deterministic
     * native identity every time), because the runtime calls it again when an earlier outcome was unknown.
     */
    Submission submit(ExecutionCommand command);

    /**
     * Finds this attempt's native execution by its deterministic identity, creating nothing. Used after a
     * crash during submit and on RECONCILE.
     *
     * <ul>
     *   <li>{@code Optional.empty()}: definitely not there;
     *   <li>ACKNOWLEDGED: found, and it carries this attempt's idempotency key;
     *   <li>REJECTED: something else holds the identity (never adopted);
     *   <li>UNCERTAIN: could not tell now (for example the API is unavailable); try again later.
     * </ul>
     *
     * The default says the adapter cannot look up; the runtime then reports UNKNOWN, as before.
     */
    default Optional<Submission> lookup(ExecutionCommand command) {
        return Optional.of(new Submission(Disposition.UNCERTAIN, null, null, LOOKUP_UNSUPPORTED));
    }

    /** Evidence source recorded with this adapter's receipts, e.g. KUBERNETES_API or SIMULATOR. */
    default String evidenceSource() {
        return "NATIVE_API";
    }

    enum Disposition {
        ACKNOWLEDGED,
        REJECTED,
        UNCERTAIN
    }

    record Submission(Disposition disposition, String nativeId, String nativeStatus, String evidenceRef) {
        public Submission {
            if (disposition == null || evidenceRef == null || evidenceRef.isBlank()) {
                throw new IllegalArgumentException("Submission requires disposition and evidence");
            }
            if (disposition == Disposition.ACKNOWLEDGED && (nativeId == null || nativeId.isBlank())) {
                throw new IllegalArgumentException("Submission acknowledgment requires a native identity");
            }
        }

        public boolean lookupUnsupported() {
            return disposition == Disposition.UNCERTAIN && LOOKUP_UNSUPPORTED.equals(evidenceRef);
        }
    }
}
