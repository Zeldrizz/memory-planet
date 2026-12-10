-- Ready-event work must remain attached to its storage owner like every other
-- active background job. Existing rows of the earlier kinds keep their checks.
ALTER TABLE app.jobs DROP CONSTRAINT active_background_job_owner;

ALTER TABLE app.jobs ADD CONSTRAINT active_background_job_owner CHECK (
    kind NOT IN ('PRIVACY_JOURNAL', 'UPLOAD_SAGA', 'ATTACHMENT_ACTION',
        'ECONOMY_COMMAND', 'ASSET_REFRESH')
    OR state IN ('SUCCEEDED', 'FAILED', 'CANCELLED')
    OR owner_id IS NOT NULL
);
