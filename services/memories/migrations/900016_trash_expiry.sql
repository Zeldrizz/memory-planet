-- The background reader takes one overdue lead from each active owner bucket.
CREATE INDEX memories_trash_expiry
    ON app.memories(runtime.owner_bucket(owner_id), purge_after, id)
    WHERE state='TRASHED' AND purge_after IS NOT NULL;
