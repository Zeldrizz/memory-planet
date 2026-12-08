-- Backfill only from the service's authoritative aggregate rows. Missing
-- active owners stop migration instead of silently abandoning accepted work.
UPDATE app.jobs j SET owner_id=p.owner_id FROM app.privacy_intents p
WHERE j.kind='PRIVACY_JOURNAL' AND j.aggregate_type='privacy_intent'
    AND j.aggregate_id=p.id AND j.owner_id IS NULL;

UPDATE app.jobs j SET owner_id=u.owner_id FROM app.upload_sagas u
WHERE j.kind='UPLOAD_SAGA' AND j.aggregate_type='upload_saga'
    AND j.aggregate_id=u.id AND j.owner_id IS NULL;

UPDATE app.jobs j SET owner_id=a.owner_id FROM app.attachment_actions a
WHERE j.kind='ATTACHMENT_ACTION' AND j.aggregate_type='attachment_action'
    AND j.aggregate_id=a.id AND j.owner_id IS NULL;

UPDATE app.jobs j SET owner_id=e.owner_id FROM app.economy_commands e
WHERE j.kind='ECONOMY_COMMAND' AND j.aggregate_type='economy_command'
    AND j.aggregate_id=e.id AND j.owner_id IS NULL;

ALTER TABLE app.jobs ADD CONSTRAINT active_background_job_owner CHECK (
    kind NOT IN ('PRIVACY_JOURNAL','UPLOAD_SAGA','ATTACHMENT_ACTION','ECONOMY_COMMAND')
    OR state IN ('SUCCEEDED','FAILED','CANCELLED') OR owner_id IS NOT NULL
);

ALTER TABLE app.jobs ADD COLUMN owner_bucket integer
    GENERATED ALWAYS AS(runtime.owner_bucket(owner_id)) STORED;
CREATE INDEX jobs_owner_ready ON app.jobs(owner_bucket,available_at,id)
    WHERE state IN ('PENDING','RETRY_WAIT','RUNNING');
