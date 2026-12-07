-- Preserve only lifecycle provenance needed to distinguish a cancelled old
-- transfer from a user-deleted asset after transfer reconciliation.
CREATE TABLE app.restore_transfer_sources (
 restore_id uuid NOT NULL,
 asset_id uuid NOT NULL,
 owner_id uuid NOT NULL,
 memory_id uuid NOT NULL,
 upload_id uuid NOT NULL,
 state text NOT NULL,
 PRIMARY KEY(restore_id,asset_id)
);
REVOKE ALL ON app.restore_transfer_sources FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_transfer_sources FROM mp_media_runtime;
