-- Audit 2026-12-18: F-02 (RECONCILING is claimable), F-06 (timestamps so finished rows can be deleted).

ALTER TABLE command_inbox ADD COLUMN received_at timestamptz NOT NULL DEFAULT now();
ALTER TABLE control_inbox ADD COLUMN received_at timestamptz NOT NULL DEFAULT now();
ALTER TABLE attempt_intent ADD COLUMN updated_at timestamptz NOT NULL DEFAULT now();

CREATE INDEX command_inbox_received_idx ON command_inbox (received_at);
CREATE INDEX control_inbox_received_idx ON control_inbox (received_at);
CREATE INDEX quarantine_recorded_idx ON command_quarantine (recorded_at);
CREATE INDEX attempt_final_idx ON attempt_intent (updated_at)
    WHERE state IN ('SUCCEEDED', 'FAILED', 'TIMED_OUT', 'CANCELLED', 'UNKNOWN');
CREATE INDEX attempt_state_idx ON attempt_intent (state);
CREATE INDEX outbox_attempt_all_idx ON observation_outbox (attempt_id);

DROP INDEX attempt_available_idx;
CREATE INDEX attempt_available_idx ON attempt_intent (available_at, id)
    WHERE state IN ('PENDING', 'DISPATCHING', 'SUBMITTED', 'RUNNING', 'RECONCILING');
CREATE INDEX quarantine_fingerprint_idx ON command_quarantine (fingerprint);
