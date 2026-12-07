-- Public export history survives physical ZIP cleanup. These values are metadata,
-- never a capability to download an expired/cancelled export.
ALTER TABLE app.workflows
 ADD COLUMN result_bytes bigint CHECK(result_bytes>=0),
 ADD COLUMN result_sha256 text CHECK(result_sha256 ~ '^[a-f0-9]{64}$');
UPDATE app.workflows SET result_bytes=(output->>'bytes')::bigint,
 result_sha256=output->>'sha256' WHERE kind='EXPORT' AND output IS NOT NULL;
