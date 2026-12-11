-- Preserve prior recovery provenance when a later backup is restored again.
CREATE TABLE runtime.restore_history (
 restore_id uuid PRIMARY KEY,
 barrier_snapshot jsonb NOT NULL,
 archived_at timestamptz NOT NULL DEFAULT now()
);
REVOKE ALL ON runtime.restore_history FROM PUBLIC;
REVOKE ALL ON runtime.restore_history FROM mp_archives_runtime;

-- Receipts belong to one restore attempt; historical proofs remain auditable.
ALTER TABLE app.restore_account_fences
 ADD COLUMN restore_id uuid GENERATED ALWAYS AS ((stamp->>'restore_id')::uuid) STORED NOT NULL;
ALTER TABLE app.restore_account_fences DROP CONSTRAINT restore_account_fences_pkey;
ALTER TABLE app.restore_account_fences ADD PRIMARY KEY(restore_id,owner_id);
