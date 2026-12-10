ALTER TABLE app.restore_storage
    ADD COLUMN replica_id uuid,
    ADD COLUMN replica_manifest_sha256 text,
    ADD CONSTRAINT replica_manifest_bound CHECK (
        replica_manifest_sha256 IS NULL OR
        (replica_id IS NOT NULL AND replica_manifest_sha256 ~ '^[0-9a-f]{64}$')
    );

ALTER TABLE app.restore_objects
    ADD COLUMN replica_pinned boolean NOT NULL DEFAULT false,
    ADD CONSTRAINT replica_receipt_without_write CHECK (
        NOT replica_pinned OR (verified_at IS NOT NULL AND write_claimed_at IS NULL)
    );
