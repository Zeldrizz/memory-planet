CREATE TABLE app.export_snapshots (
 id uuid PRIMARY KEY,
 owner_id uuid NOT NULL REFERENCES app.subjects(id),
 generation bigint NOT NULL CHECK(generation>0),
 owner_generation bigint NOT NULL CHECK(owner_generation>0),
 recovery_epoch uuid NOT NULL,
 state text NOT NULL CHECK(state IN('SEALED','CLOSED')),
 snapshot_at timestamptz,
 source_revision bigint,
 item_count bigint NOT NULL DEFAULT 0,
 library jsonb,
 created_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(owner_id,id)
);
CREATE INDEX export_snapshots_owner ON app.export_snapshots(owner_id,state);
CREATE TABLE app.export_snapshot_items (
 snapshot_id uuid NOT NULL REFERENCES app.export_snapshots(id),
 memory_id uuid NOT NULL,
 memory_generation bigint NOT NULL,
 ordinal bigint NOT NULL,
 item jsonb NOT NULL,
 slots jsonb NOT NULL,
 PRIMARY KEY(snapshot_id,ordinal),
 UNIQUE(snapshot_id,memory_id),
 CHECK(octet_length(item::text)+octet_length(slots::text)<=2097152)
);
