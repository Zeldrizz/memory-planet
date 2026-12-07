CREATE TABLE app.restore_object_deletions (
 restore_id uuid NOT NULL,
 blob_id uuid NOT NULL REFERENCES app.blob_objects(id),
 token uuid NOT NULL UNIQUE,
 target_key text NOT NULL,
 bytes bigint NOT NULL,
 sha256 text NOT NULL,
 deleted_at timestamptz,
 PRIMARY KEY(restore_id,blob_id)
);
REVOKE ALL ON app.restore_object_deletions FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_object_deletions FROM mp_media_runtime;
