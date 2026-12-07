-- Per-owner offline reconciliation receipts, never runtime write authority.
CREATE TABLE app.restore_attachments (
 restore_id uuid NOT NULL,
 asset_id uuid NOT NULL,
 request_hash text NOT NULL CHECK(request_hash ~ '^[0-9a-f]{64}$'),
 response jsonb NOT NULL,
 reconciled_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(restore_id,asset_id)
);
REVOKE ALL ON app.restore_attachments FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_attachments FROM mp_memories_runtime;
