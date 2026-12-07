-- Operator-only restoration receipts are local Media state. Runtime cannot
-- acknowledge bytes, rewrite restore mappings or select another target bucket.
CREATE TABLE app.restore_storage (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 restore_id uuid NOT NULL,
 source_bucket text NOT NULL,
 target_bucket text NOT NULL,
 journal_digest text NOT NULL CHECK(journal_digest ~ '^[0-9a-f]{64}$'),
 planned_at timestamptz NOT NULL DEFAULT now(),
 verified_at timestamptz,
 CHECK(source_bucket<>target_bucket)
);
CREATE TABLE app.restore_objects (
 restore_id uuid NOT NULL,
 blob_id uuid NOT NULL REFERENCES app.blob_objects(id),
 source_key text NOT NULL,
 target_key text NOT NULL UNIQUE,
 bytes bigint NOT NULL CHECK(bytes>=0),
 sha256 text NOT NULL CHECK(sha256 ~ '^[0-9a-f]{64}$'),
 verified_at timestamptz,
 PRIMARY KEY(restore_id,blob_id)
);
REVOKE ALL ON app.restore_storage,app.restore_objects FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_storage,app.restore_objects FROM mp_media_runtime;
