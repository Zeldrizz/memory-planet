CREATE TABLE app.import_sources (
    workflow_id uuid PRIMARY KEY REFERENCES app.workflows(id),
    upload_id uuid NOT NULL UNIQUE,
    input jsonb,
    verified_bytes bigint,
    verified_sha256 text
);
CREATE TABLE app.import_items (
    workflow_id uuid NOT NULL REFERENCES app.workflows(id),
    source_key uuid NOT NULL,
    ordinal bigint NOT NULL CHECK(ordinal>0),
    source_hash bytea NOT NULL CHECK(octet_length(source_hash)=32),
    source_snapshot jsonb NOT NULL CHECK(octet_length(source_snapshot::text)<=2097152),
    state text NOT NULL DEFAULT 'PENDING' CHECK(state IN('PENDING','APPLYING','APPLIED','FAILED','CANCELLED')),
    memory_id uuid,
    error_code text,
    PRIMARY KEY(workflow_id,source_key),
    UNIQUE(workflow_id,ordinal)
);
