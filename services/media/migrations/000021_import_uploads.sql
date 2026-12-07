-- A portable archive is a temporary source, not a fake memory/attachment.
ALTER TABLE app.upload_sessions ALTER COLUMN asset_id DROP NOT NULL;
ALTER TABLE app.upload_sessions ADD COLUMN archive_workflow_id uuid UNIQUE REFERENCES app.archive_workflows(id);
ALTER TABLE app.upload_sessions ADD COLUMN filename text NOT NULL DEFAULT '';
ALTER TABLE app.upload_sessions ADD CONSTRAINT upload_owner_kind CHECK (
    (asset_id IS NOT NULL AND archive_workflow_id IS NULL)
    OR (asset_id IS NULL AND archive_workflow_id IS NOT NULL AND reservation_bytes=0)
);
