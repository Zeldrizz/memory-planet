-- Attempts write the same immutable checksum. Every admitted attempt fences
-- garbage collection independently, including a timed-out previous request.
CREATE TABLE app.import_file_writes (
 id uuid PRIMARY KEY,
 workflow_id uuid NOT NULL REFERENCES app.archive_workflows(id),
 upload_id uuid NOT NULL REFERENCES app.upload_sessions(id),
 blob_id uuid NOT NULL REFERENCES app.blob_objects(id),
 owner_id uuid NOT NULL REFERENCES app.storage_accounts(owner_id),
 generation bigint NOT NULL,
 recovery_epoch uuid NOT NULL,
 state text NOT NULL DEFAULT 'IN_FLIGHT' CHECK(state IN('IN_FLIGHT','SETTLED','UNCERTAIN')),
 not_before timestamptz NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX import_file_writes_pending ON app.import_file_writes(blob_id,not_before) WHERE state<>'SETTLED';
