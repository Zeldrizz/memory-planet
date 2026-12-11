-- Negative workflow fences remain after closure; source identifiers never
-- become destination IDs and are not foreign keys to another service's DB.
CREATE TABLE app.import_workflows (
    id uuid PRIMARY KEY,
    owner_id uuid NOT NULL REFERENCES app.subjects(id),
    generation bigint NOT NULL CHECK(generation>0),
    owner_generation bigint NOT NULL CHECK(owner_generation>0),
    recovery_epoch uuid NOT NULL,
    closed boolean NOT NULL DEFAULT false
);
CREATE INDEX import_workflows_owner ON app.import_workflows(owner_id,id);
CREATE TABLE app.import_library_receipts (
    workflow_id uuid NOT NULL REFERENCES app.import_workflows(id),
    kind text NOT NULL CHECK(kind IN('category','tag','collection')),
    source_key uuid NOT NULL,
    request_hash bytea NOT NULL CHECK(octet_length(request_hash)=32),
    destination_id uuid NOT NULL,
    PRIMARY KEY(workflow_id,kind,source_key)
);
CREATE TABLE app.import_memory_receipts (
    workflow_id uuid NOT NULL REFERENCES app.import_workflows(id),
    source_key uuid NOT NULL,
    request_hash bytea NOT NULL CHECK(octet_length(request_hash)=32),
    memory_id uuid NOT NULL REFERENCES app.memories(id),
    memory_generation bigint NOT NULL CHECK(memory_generation>0),
    PRIMARY KEY(workflow_id,source_key),
    UNIQUE(memory_id)
);
