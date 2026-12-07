-- Workflow state belongs to Archives. These are Media's irreversible physical
-- admission fences and capacity receipts; they never depend on foreign SQL.
CREATE TABLE app.archive_capacity (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    owner_temporary_bytes bigint NOT NULL DEFAULT 68719476736 CHECK(owner_temporary_bytes>0),
    deployment_temporary_bytes bigint NOT NULL DEFAULT 274877906944
        CHECK(deployment_temporary_bytes>=owner_temporary_bytes),
    owner_active_operations integer NOT NULL DEFAULT 2 CHECK(owner_active_operations BETWEEN 1 AND 10)
);
INSERT INTO app.archive_capacity(singleton) VALUES(true);
CREATE TABLE app.archive_workflows (
    id uuid PRIMARY KEY,
    owner_id uuid NOT NULL REFERENCES app.storage_accounts(owner_id),
    kind text NOT NULL CHECK(kind IN ('IMPORT','EXPORT')),
    generation bigint NOT NULL CHECK(generation>0),
    owner_generation bigint NOT NULL CHECK(owner_generation>0),
    recovery_epoch uuid NOT NULL,
    state text NOT NULL CHECK(state IN ('ACTIVE','RETAINED','CLOSED')),
    requested_bytes bigint NOT NULL DEFAULT 0 CHECK(requested_bytes BETWEEN 0 AND 34359738368),
    reserved_bytes bigint NOT NULL DEFAULT 0 CHECK(reserved_bytes BETWEEN 0 AND 34359738368),
    released boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK(NOT released OR (state='CLOSED' AND reserved_bytes=0))
);
CREATE INDEX archive_capacity_live ON app.archive_workflows(owner_id,state) WHERE NOT released;
CREATE TABLE app.archive_source_pins (
    workflow_id uuid NOT NULL REFERENCES app.archive_workflows(id),
    pin_id uuid NOT NULL UNIQUE REFERENCES app.pin_workflows(id),
    asset_id uuid NOT NULL,
    memory_id uuid NOT NULL,
    blob_id uuid NOT NULL REFERENCES app.blob_objects(id),
    source jsonb NOT NULL,
    PRIMARY KEY(workflow_id,asset_id)
);
ALTER TABLE app.blob_objects ADD COLUMN archive_workflow_id uuid REFERENCES app.archive_workflows(id);
CREATE INDEX archive_workflow_objects ON app.blob_objects(archive_workflow_id,id) WHERE archive_workflow_id IS NOT NULL;
ALTER TABLE app.blob_objects ADD COLUMN health text NOT NULL DEFAULT 'HEALTHY'
    CHECK(health IN('HEALTHY','MISSING','SIZE_MISMATCH'));
