-- Durable single-use write admissions. An abandoned attempt remains recorded:
-- late S3 completion cannot collide with the replacement key or receipt.
ALTER TABLE app.restore_objects ADD COLUMN write_claimed_at timestamptz;
CREATE TABLE app.restore_object_attempts (
 restore_id uuid NOT NULL,
 blob_id uuid NOT NULL,
 target_key text PRIMARY KEY,
 bytes bigint NOT NULL CHECK(bytes>=0),
 sha256 text NOT NULL CHECK(sha256 ~ '^[0-9a-f]{64}$'),
 admitted_at timestamptz NOT NULL DEFAULT now(),
 abandoned_at timestamptz,
 FOREIGN KEY(restore_id,blob_id) REFERENCES app.restore_objects(restore_id,blob_id)
);
REVOKE ALL ON app.restore_object_attempts FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_object_attempts FROM mp_media_runtime;
