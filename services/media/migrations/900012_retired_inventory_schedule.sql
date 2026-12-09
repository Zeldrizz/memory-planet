-- The schedule is a fairness hint, never permission to delete an object.
-- Permanent negative records remain after confirmed deletion to repair late I/O.
ALTER TABLE app.blob_objects
    ADD COLUMN inventory_due_at timestamptz NOT NULL DEFAULT '-infinity';

CREATE INDEX media_retired_inventory_owner
    ON app.blob_objects(runtime.owner_bucket(owner_id), inventory_due_at, id)
    WHERE state IN ('RETIRED', 'DELETE_CLAIMED', 'DELETED');
