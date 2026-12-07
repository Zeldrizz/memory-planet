-- Resume accepted commands after an API process dies before contacting Media.
INSERT INTO app.jobs(kind,aggregate_type,aggregate_id,dedupe_key,max_attempts)
SELECT 'ADMIN_QUOTA','admin_command',id,'admin-quota:'||id::text,2147483647
FROM app.admin_commands WHERE state='ACCEPTED' AND action IN ('quota.override','quota.default')
ON CONFLICT(dedupe_key) DO NOTHING;
