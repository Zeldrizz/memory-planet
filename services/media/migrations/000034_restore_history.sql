-- Preserve prior recovery provenance when a later backup is restored again.
CREATE TABLE runtime.restore_history (
 restore_id uuid PRIMARY KEY,
 barrier_snapshot jsonb NOT NULL,
 archived_at timestamptz NOT NULL DEFAULT now()
);
REVOKE ALL ON runtime.restore_history FROM PUBLIC;
REVOKE ALL ON runtime.restore_history FROM mp_media_runtime;

-- Receipts belong to one restore attempt; historical proofs remain auditable.
ALTER TABLE app.restore_account_fences
 ADD COLUMN restore_id uuid GENERATED ALWAYS AS ((stamp->>'restore_id')::uuid) STORED NOT NULL;
ALTER TABLE app.restore_account_fences DROP CONSTRAINT restore_account_fences_pkey;
ALTER TABLE app.restore_account_fences ADD PRIMARY KEY(restore_id,owner_id);

ALTER TABLE app.restore_storage DROP CONSTRAINT restore_storage_pkey;
ALTER TABLE app.restore_storage ADD PRIMARY KEY(restore_id);
