-- Preserve prior recovery provenance when a later backup is restored again.
CREATE TABLE runtime.restore_history (
 restore_id uuid PRIMARY KEY,
 barrier_snapshot jsonb NOT NULL,
 archived_at timestamptz NOT NULL DEFAULT now()
);
REVOKE ALL ON runtime.restore_history FROM PUBLIC;
REVOKE ALL ON runtime.restore_history FROM mp_discovery_runtime;

-- Receipts belong to one restore attempt; historical proofs remain auditable.
ALTER TABLE app.restore_account_fences
 ADD COLUMN restore_id uuid GENERATED ALWAYS AS ((stamp->>'restore_id')::uuid) STORED NOT NULL;
ALTER TABLE app.restore_account_fences DROP CONSTRAINT restore_account_fences_pkey;
ALTER TABLE app.restore_account_fences ADD PRIMARY KEY(restore_id,owner_id);

ALTER TABLE app.restore_projection DROP CONSTRAINT restore_projection_pkey;
ALTER TABLE app.restore_projection DROP CONSTRAINT restore_projection_restore_id_key;
ALTER TABLE app.restore_projection ADD PRIMARY KEY(restore_id);
ALTER TABLE app.restore_projection_owners ADD COLUMN restore_id uuid;
ALTER TABLE app.restore_projection_pages ADD COLUMN restore_id uuid;
UPDATE app.restore_projection_owners SET restore_id=(SELECT restore_id FROM app.restore_projection);
UPDATE app.restore_projection_pages SET restore_id=(SELECT restore_id FROM app.restore_projection);
ALTER TABLE app.restore_projection_owners ALTER COLUMN restore_id SET NOT NULL;
ALTER TABLE app.restore_projection_pages ALTER COLUMN restore_id SET NOT NULL;
ALTER TABLE app.restore_projection_owners DROP CONSTRAINT restore_projection_owners_pkey;
ALTER TABLE app.restore_projection_pages DROP CONSTRAINT restore_projection_pages_pkey;
ALTER TABLE app.restore_projection_owners ADD PRIMARY KEY(restore_id,owner_id);
ALTER TABLE app.restore_projection_pages ADD PRIMARY KEY(restore_id,after_key);
ALTER TABLE app.restore_projection_owners ADD FOREIGN KEY(restore_id) REFERENCES app.restore_projection(restore_id);
ALTER TABLE app.restore_projection_pages ADD FOREIGN KEY(restore_id) REFERENCES app.restore_projection(restore_id);
