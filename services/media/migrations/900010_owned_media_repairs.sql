-- Completion is derived maintenance progress, not an execution permission.
-- NULL keeps existing failed attempts eligible for an owner-scoped inspection.
ALTER TABLE app.jobs ADD COLUMN repair_completed_at timestamptz;
CREATE INDEX media_failed_job_repairs ON app.jobs(owner_bucket,updated_at,id)
    WHERE state='FAILED' AND repair_completed_at IS NULL
      AND kind IN ('MEDIA_IMAGE','MEDIA_VIDEO','MEDIA_AUDIO','MEDIA_ATTACHMENT','MEDIA_PROCESS');
CREATE INDEX media_pending_upload_repairs ON app.upload_sessions((runtime.owner_bucket(owner_id)),expires_at,id)
    WHERE state IN ('INITIALIZING','UPLOADING','FINALIZING','REJECTED');
CREATE INDEX media_failed_original_repairs ON app.physical_assets((runtime.owner_bucket(owner_id)),id)
    WHERE state='FAILED' AND NOT original_available;
