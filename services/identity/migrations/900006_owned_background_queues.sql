-- Quota commands live with their author. This is placement, not a requirement
-- that the author retain a live session while the accepted command executes.
UPDATE app.jobs j SET owner_id=c.actor_id
FROM app.admin_commands c
WHERE j.kind='ADMIN_QUOTA' AND j.aggregate_type='admin_command'
  AND j.aggregate_id=c.id AND j.owner_id IS NULL;

ALTER TABLE app.jobs ADD CONSTRAINT background_job_owner_required
  CHECK(kind NOT IN ('MAIL','PRIVACY_JOURNAL','ADMIN_QUOTA') OR owner_id IS NOT NULL);
ALTER TABLE app.jobs ADD COLUMN owner_bucket integer
  GENERATED ALWAYS AS(runtime.owner_bucket(owner_id)) STORED;
CREATE INDEX jobs_bucket_pending ON app.jobs(owner_bucket,kind,available_at,id)
  WHERE state IN ('PENDING','RETRY_WAIT');
CREATE INDEX jobs_bucket_expired ON app.jobs(owner_bucket,kind,lease_until,id)
  WHERE state='RUNNING';

ALTER TABLE app.account_provisioning ADD COLUMN owner_bucket integer
  GENERATED ALWAYS AS(runtime.owner_bucket(owner_id)) STORED;
CREATE INDEX provisioning_bucket_pending ON app.account_provisioning(owner_bucket,available_at,id)
  WHERE state='PENDING';
