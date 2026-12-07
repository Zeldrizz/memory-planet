-- Preserve prior recovery provenance when a later backup is restored again.
CREATE TABLE runtime.restore_history (
 restore_id uuid PRIMARY KEY,
 barrier_snapshot jsonb NOT NULL,
 archived_at timestamptz NOT NULL DEFAULT now()
);
REVOKE ALL ON runtime.restore_history FROM PUBLIC;
REVOKE ALL ON runtime.restore_history FROM mp_identity_runtime;
