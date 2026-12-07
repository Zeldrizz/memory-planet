CREATE SCHEMA IF NOT EXISTS app;
CREATE TABLE app.runtime_control (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    recovery_epoch uuid,
    restore_required boolean NOT NULL DEFAULT false
);
INSERT INTO app.runtime_control(singleton) VALUES(true);
CREATE TABLE app.owners (
    id uuid PRIMARY KEY,
    generation bigint NOT NULL CHECK(generation>0),
    identity_version bigint NOT NULL CHECK(identity_version>0),
    tombstoned boolean NOT NULL DEFAULT false
);
CREATE TABLE app.workflows (
    id uuid PRIMARY KEY,
    owner_id uuid NOT NULL REFERENCES app.owners(id),
    kind text NOT NULL CHECK(kind IN('EXPORT','IMPORT')),
    generation bigint NOT NULL DEFAULT 1 CHECK(generation>0),
    owner_generation bigint NOT NULL CHECK(owner_generation>0),
    recovery_epoch uuid NOT NULL,
    state text NOT NULL,
    closed boolean NOT NULL DEFAULT false,
    admitted boolean NOT NULL DEFAULT false,
    phase text NOT NULL DEFAULT 'SNAPSHOT',
    snapshot_at timestamptz,
    snapshot_revision bigint,
    snapshot_count bigint,
    library jsonb,
    checkpoint bigint NOT NULL DEFAULT 0,
    reservation_bytes bigint NOT NULL DEFAULT 603979776 CHECK(reservation_bytes BETWEEN 0 AND 34359738368),
    counts jsonb NOT NULL DEFAULT '{}',
    validation jsonb,
    output jsonb,
    error_code text,
    version bigint NOT NULL DEFAULT 1 CHECK(version>0),
    lease_token uuid,
    lease_until timestamptz,
    attempts integer NOT NULL DEFAULT 0,
    available_at timestamptz NOT NULL DEFAULT now(),
    cleanup_complete boolean NOT NULL DEFAULT false,
    expires_at timestamptz NOT NULL DEFAULT now()+interval '24 hours',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK((kind='EXPORT' AND state IN('PENDING','RUNNING','READY','FAILED','CANCELLED','EXPIRED'))
        OR (kind='IMPORT' AND state IN('UPLOADING','VALIDATING','READY_TO_APPLY','APPLYING','COMPLETED','PARTIAL','FAILED','CANCELLED','EXPIRED')))
);
CREATE INDEX workflows_owner ON app.workflows(owner_id,created_at DESC,id DESC);
CREATE INDEX workflows_due ON app.workflows(available_at,id) WHERE NOT cleanup_complete;
CREATE TABLE app.request_receipts (
    owner_id uuid NOT NULL REFERENCES app.owners(id),
    scope text NOT NULL,
    key text NOT NULL CHECK(octet_length(key) BETWEEN 1 AND 128),
    request_hash bytea NOT NULL CHECK(octet_length(request_hash)=32),
    workflow_id uuid NOT NULL REFERENCES app.workflows(id),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(owner_id,scope,key)
);
CREATE TABLE app.export_items (
    workflow_id uuid NOT NULL REFERENCES app.workflows(id),
    ordinal bigint NOT NULL CHECK(ordinal>0),
    memory_id uuid NOT NULL,
    item jsonb NOT NULL,
    slots jsonb NOT NULL,
    PRIMARY KEY(workflow_id,ordinal),
    UNIQUE(workflow_id,memory_id),
    CHECK(octet_length(item::text)+octet_length(slots::text)<=2097152)
);
CREATE TABLE app.account_deletions (
    workflow_id uuid PRIMARY KEY,
    owner_id uuid NOT NULL UNIQUE REFERENCES app.owners(id),
    generation bigint NOT NULL CHECK(generation>0),
    recovery_epoch uuid NOT NULL,
    journal_reference text NOT NULL,
    completed_at timestamptz
);
