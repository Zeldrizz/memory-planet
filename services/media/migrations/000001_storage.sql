-- Media owns physical objects and quotas. UUIDs from other services are opaque
-- references; no foreign tables, extensions, views or credentials are required.
CREATE SCHEMA IF NOT EXISTS app;
CREATE TABLE app.runtime_control (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    restore_required boolean NOT NULL DEFAULT false,
    recovery_epoch uuid,
    updated_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO app.runtime_control(singleton) VALUES (true);

CREATE TABLE app.storage_policy (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    default_limit_bytes bigint NOT NULL DEFAULT 1073741824 CHECK (default_limit_bytes >= 0),
    version bigint NOT NULL DEFAULT 1 CHECK (version > 0)
);
INSERT INTO app.storage_policy(singleton) VALUES (true);
CREATE TABLE app.storage_accounts (
    owner_id uuid PRIMARY KEY,
    generation bigint NOT NULL CHECK (generation > 0),
    identity_version bigint NOT NULL CHECK (identity_version > 0),
    tombstoned boolean NOT NULL DEFAULT false,
    limit_bytes bigint NOT NULL CHECK (limit_bytes >= 0),
    override_bytes bigint CHECK (override_bytes >= 0),
    committed_bytes bigint NOT NULL DEFAULT 0 CHECK (committed_bytes >= 0),
    reserved_bytes bigint NOT NULL DEFAULT 0 CHECK (reserved_bytes >= 0),
    version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE app.account_provisioning (
    workflow_id uuid PRIMARY KEY,
    owner_id uuid NOT NULL UNIQUE REFERENCES app.storage_accounts(owner_id),
    generation bigint NOT NULL CHECK (generation > 0),
    recovery_epoch uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE app.blob_objects (
    id uuid PRIMARY KEY,
    owner_id uuid NOT NULL REFERENCES app.storage_accounts(owner_id),
    purpose text NOT NULL CHECK (purpose IN ('ORIGINAL','VARIANT','IMPORT','EXPORT')),
    object_key text NOT NULL UNIQUE,
    state text NOT NULL DEFAULT 'RESERVED'
        CHECK (state IN ('RESERVED','AVAILABLE','RETIRED','DELETE_CLAIMED','DELETED')),
    expected_bytes bigint NOT NULL CHECK (expected_bytes >= 0),
    actual_bytes bigint CHECK (actual_bytes >= 0),
    sha256 text,
    mime text,
    recovery_epoch uuid NOT NULL,
    retirement_id uuid,
    delete_claim uuid,
    deleted_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((state IN ('DELETE_CLAIMED','DELETED')) = (delete_claim IS NOT NULL))
);
CREATE TABLE app.physical_assets (
    id uuid PRIMARY KEY,
    owner_id uuid NOT NULL REFERENCES app.storage_accounts(owner_id),
    memory_id uuid NOT NULL,
    upload_id uuid NOT NULL UNIQUE,
    owner_generation bigint NOT NULL CHECK (owner_generation > 0),
    memory_generation bigint NOT NULL CHECK (memory_generation > 0),
    generation bigint NOT NULL CHECK (generation > 0),
    recovery_epoch uuid NOT NULL,
    kind text NOT NULL CHECK (kind IN ('IMAGE','VIDEO','AUDIO','ATTACHMENT')),
    filename text NOT NULL,
    original_blob_id uuid NOT NULL REFERENCES app.blob_objects(id),
    state text NOT NULL DEFAULT 'AWAITING_UPLOAD'
        CHECK (state IN ('AWAITING_UPLOAD','VERIFYING','PROCESSING','READY','FAILED','PURGING','PURGED','CANCELLED')),
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    manifest_id uuid,
    original_available boolean NOT NULL DEFAULT false,
    source_quality text NOT NULL DEFAULT 'ORIGINAL',
    failure_code text,
    metadata jsonb NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX physical_assets_owner ON app.physical_assets(owner_id,id);
CREATE TABLE app.upload_sessions (
    id uuid PRIMARY KEY,
    owner_id uuid NOT NULL REFERENCES app.storage_accounts(owner_id),
    asset_id uuid NOT NULL UNIQUE REFERENCES app.physical_assets(id),
    blob_id uuid NOT NULL UNIQUE REFERENCES app.blob_objects(id),
    preparation jsonb NOT NULL,
    preparation_hash bytea NOT NULL CHECK (octet_length(preparation_hash)=32),
    expected_bytes bigint NOT NULL CHECK (expected_bytes > 0),
    expected_sha256 text NOT NULL DEFAULT '',
    reservation_bytes bigint NOT NULL CHECK (reservation_bytes >= 0),
    reservation_settled boolean NOT NULL DEFAULT false,
    part_size bigint NOT NULL DEFAULT 8388608 CHECK (part_size > 0),
    part_count integer NOT NULL CHECK (part_count > 0),
    storage_id text,
    state text NOT NULL DEFAULT 'INITIALIZING'
        CHECK (state IN ('INITIALIZING','UPLOADING','FINALIZING','STORED','ABORTING','ABORTED','EXPIRED','REJECTED')),
    generation bigint NOT NULL DEFAULT 1 CHECK (generation > 0),
    expires_at timestamptz NOT NULL DEFAULT now()+interval '24 hours',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX uploads_active ON app.upload_sessions(owner_id,state);
CREATE TABLE app.upload_parts (
    upload_id uuid NOT NULL REFERENCES app.upload_sessions(id),
    part_number integer NOT NULL CHECK (part_number > 0),
    expected_bytes bigint NOT NULL CHECK (expected_bytes > 0),
    expected_sha256 text NOT NULL,
    reported_etag text NOT NULL DEFAULT '',
    PRIMARY KEY(upload_id,part_number)
);
CREATE TABLE app.physical_variants (
    id uuid PRIMARY KEY,
    asset_id uuid NOT NULL REFERENCES app.physical_assets(id),
    generation bigint NOT NULL,
    manifest_id uuid NOT NULL,
    blob_id uuid NOT NULL UNIQUE REFERENCES app.blob_objects(id),
    role text NOT NULL,
    mime text NOT NULL,
    bytes bigint NOT NULL CHECK (bytes >= 0),
    sha256 text NOT NULL,
    width integer,
    height integer,
    duration_ms bigint,
    metadata_sanitized boolean NOT NULL,
    UNIQUE(asset_id,generation,role)
);
CREATE TABLE app.attachment_actions (
    id uuid PRIMARY KEY,
    action jsonb NOT NULL,
    action_hash bytea NOT NULL CHECK (octet_length(action_hash)=32),
    owner_id uuid NOT NULL REFERENCES app.storage_accounts(owner_id),
    asset_id uuid NOT NULL,
    state text NOT NULL CHECK (state IN ('ACCEPTED','COMPLETE','OBSOLETE')),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE app.pin_workflows (
    id uuid PRIMARY KEY,
    caller text NOT NULL CHECK (caller IN ('archives','operator')),
    owner_id uuid NOT NULL REFERENCES app.storage_accounts(owner_id),
    recovery_epoch uuid NOT NULL,
    request_hash bytea NOT NULL CHECK (octet_length(request_hash)=32),
    state text NOT NULL DEFAULT 'ACTIVE' CHECK (state IN ('ACTIVE','RELEASED')),
    created_at timestamptz NOT NULL DEFAULT now(),
    released_at timestamptz
);
CREATE TABLE app.blob_pins (
    workflow_id uuid NOT NULL REFERENCES app.pin_workflows(id),
    blob_id uuid NOT NULL REFERENCES app.blob_objects(id),
    PRIMARY KEY(workflow_id,blob_id)
);
CREATE INDEX blob_pins_object ON app.blob_pins(blob_id);
