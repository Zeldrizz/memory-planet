-- Only identifiers are retained. Current coordinates are read under the owner
-- revision lock, and missing history falls back to a full bounded snapshot.
CREATE TABLE app.projection_changes (
 owner_id uuid NOT NULL REFERENCES app.subjects(id),
 revision bigint NOT NULL CHECK(revision>0),
 memory_id uuid,
 requires_snapshot boolean NOT NULL,
 PRIMARY KEY(owner_id,revision)
);
