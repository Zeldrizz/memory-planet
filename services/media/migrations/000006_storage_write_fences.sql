-- A cancelled worker cannot erase an external write already admitted in SQL.
-- Unknown outcomes keep a bounded quiescence horizon; permanent delete claims
-- remain reconcilable afterwards and never authorize a new write or pin.
CREATE TABLE app.storage_writes (
    id uuid PRIMARY KEY,
    owner_id uuid NOT NULL REFERENCES app.storage_accounts(owner_id),
    blob_id uuid NOT NULL REFERENCES app.blob_objects(id),
    job_id uuid NOT NULL REFERENCES app.jobs(id),
    lease_token uuid NOT NULL,
    recovery_epoch uuid NOT NULL,
    state text NOT NULL DEFAULT 'IN_FLIGHT' CHECK(state IN ('IN_FLIGHT','SETTLED','UNCERTAIN')),
    not_before timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz
);
CREATE INDEX writes_blob_pending ON app.storage_writes(blob_id,not_before) WHERE state<>'SETTLED';
