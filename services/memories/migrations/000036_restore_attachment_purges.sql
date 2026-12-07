CREATE TABLE app.restore_attachment_purges (
 restore_id uuid NOT NULL,
 asset_id uuid NOT NULL,
 previous_hash text NOT NULL CHECK(previous_hash ~ '^[0-9a-f]{64}$'),
 response jsonb NOT NULL,
 PRIMARY KEY(restore_id,asset_id),
 FOREIGN KEY(restore_id,asset_id) REFERENCES app.restore_attachments(restore_id,asset_id)
);
REVOKE ALL ON app.restore_attachment_purges FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_attachment_purges FROM mp_memories_runtime;
CREATE TABLE app.restore_attachment_purge_graph (
 restore_id uuid PRIMARY KEY,
 proof jsonb NOT NULL
);
REVOKE ALL ON app.restore_attachment_purge_graph FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_attachment_purge_graph FROM mp_memories_runtime;
