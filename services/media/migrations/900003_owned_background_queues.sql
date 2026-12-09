-- Recover a missing owner only from the authoritative aggregate. Quota policy
-- receipt jobs belong to a separate control workflow, not a user's shard.
WITH owners AS (
    SELECT 'upload'::text kind,id,owner_id FROM app.upload_sessions
    UNION ALL SELECT 'archive_upload',id,owner_id FROM app.upload_sessions WHERE archive_workflow_id IS NOT NULL
    UNION ALL SELECT 'asset',id,owner_id FROM app.physical_assets
    UNION ALL SELECT 'attachment_action',id,owner_id FROM app.attachment_actions
    UNION ALL SELECT 'upload_cancellation',id,owner_id FROM app.upload_cancellations
    UNION ALL SELECT 'privacy_intent',id,owner_id FROM app.privacy_intents
    UNION ALL SELECT 'account_deletion',workflow_id,owner_id FROM app.account_deletions
    UNION ALL SELECT 'economy',id,owner_id FROM app.economy_requests
)
UPDATE app.jobs j SET owner_id=o.owner_id FROM owners o
WHERE j.owner_id IS NULL AND j.aggregate_type=o.kind AND j.aggregate_id=o.id;

ALTER TABLE app.jobs ADD CONSTRAINT active_media_job_owner CHECK (
    kind NOT IN ('UPLOAD_INIT','UPLOAD_COMPLETE','MEDIA_IMAGE','MEDIA_VIDEO','MEDIA_AUDIO',
        'MEDIA_ATTACHMENT','MEDIA_PROCESS','PRIVACY_JOURNAL','ATTACHMENT_CLEANUP',
        'ACTION_RECEIPT','UPLOAD_CANCEL','ASSET_RESULT','ACCOUNT_CLEANUP','MEDIA_ECONOMY')
    OR state IN ('SUCCEEDED','FAILED','CANCELLED') OR owner_id IS NOT NULL
);
ALTER TABLE app.jobs ADD COLUMN owner_bucket integer
    GENERATED ALWAYS AS(runtime.owner_bucket(owner_id)) STORED;
CREATE INDEX media_jobs_owner_ready ON app.jobs(owner_bucket,kind,available_at,id)
    WHERE state IN ('PENDING','RETRY_WAIT','RUNNING');

-- A lease may change; its owner, resource and operation cannot. A plain binding
-- read is therefore safe before the domain's owner -> asset -> job lock order.
CREATE FUNCTION app.guard_media_job_binding() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.id,NEW.owner_id,NEW.kind,NEW.aggregate_type,NEW.aggregate_id,NEW.aggregate_generation,
        NEW.dedupe_key,NEW.correlation_id,NEW.created_at) IS DISTINCT FROM
       (OLD.id,OLD.owner_id,OLD.kind,OLD.aggregate_type,OLD.aggregate_id,OLD.aggregate_generation,
        OLD.dedupe_key,OLD.correlation_id,OLD.created_at) THEN
        RAISE EXCEPTION 'immutable Media job binding' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER media_job_binding BEFORE UPDATE ON app.jobs
    FOR EACH ROW EXECUTE FUNCTION app.guard_media_job_binding();
REVOKE ALL ON FUNCTION app.guard_media_job_binding() FROM PUBLIC;
