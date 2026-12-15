package io.atlas.platform.contracts;

public interface NativeExecutionAdapter {
    Submission submit(ExecutionCommand command);

    /** Evidence source recorded with this adapter's receipts, e.g. KUBERNETES_API or SIMULATOR. */
    default String evidenceSource() {
        return "NATIVE_API";
    }

    enum Disposition { ACKNOWLEDGED, REJECTED, UNCERTAIN }

    record Submission(Disposition disposition, String nativeId, String nativeStatus, String evidenceRef) {
        public Submission {
            if (disposition == null || evidenceRef == null || evidenceRef.isBlank()) {
                throw new IllegalArgumentException("Submission requires disposition and evidence");
            }
            if (disposition == Disposition.ACKNOWLEDGED && (nativeId == null || nativeId.isBlank())) {
                throw new IllegalArgumentException("Submission acknowledgment requires a native identity");
            }
        }
    }
}
