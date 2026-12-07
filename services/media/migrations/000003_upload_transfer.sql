ALTER TABLE app.upload_sessions ADD COLUMN finalize_manifest_hash text;
ALTER TABLE app.upload_sessions ADD COLUMN renew_count integer NOT NULL DEFAULT 0 CHECK (renew_count BETWEEN 0 AND 3);
ALTER TABLE app.blob_objects ADD COLUMN accounted_bytes bigint NOT NULL DEFAULT 0 CHECK (accounted_bytes >= 0);
ALTER TABLE app.blob_objects ADD COLUMN write_job_id uuid;
ALTER TABLE app.blob_objects ADD COLUMN write_lease_token uuid;
ALTER TABLE app.physical_assets ADD COLUMN processing_recipe text;
