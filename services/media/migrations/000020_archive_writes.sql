CREATE TABLE app.archive_writes (
    id uuid PRIMARY KEY,
    workflow_id uuid NOT NULL REFERENCES app.archive_workflows(id),
    blob_id uuid NOT NULL UNIQUE REFERENCES app.blob_objects(id),
    owner_id uuid NOT NULL REFERENCES app.storage_accounts(owner_id),
    recovery_epoch uuid NOT NULL,
    generation bigint NOT NULL,
    state text NOT NULL DEFAULT 'IN_FLIGHT' CHECK(state IN('IN_FLIGHT','SETTLED','UNCERTAIN')),
    not_before timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX archive_writes_pending ON app.archive_writes(blob_id,not_before) WHERE state<>'SETTLED';
