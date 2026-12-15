package io.atlas.platform.contracts;

/**
 * Optional port: can this worker reach and use its native platform right now? Read-only, bounded
 * timeout. A failed probe never implies that any job failed (UCS §8).
 */
public interface NativeHealthProbe {
    Health check();

    record Health(boolean ok, String detail) {}
}
