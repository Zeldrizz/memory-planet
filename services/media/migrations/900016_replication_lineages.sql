CREATE TABLE app.object_replication_lineages (
    replica_id uuid PRIMARY KEY,
    recovery_epoch uuid NOT NULL UNIQUE,
    source_bucket text NOT NULL,
    target_bucket text NOT NULL CHECK (target_bucket <> source_bucket),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (replica_id, recovery_epoch),
    UNIQUE (replica_id, recovery_epoch, source_bucket, target_bucket)
);
INSERT INTO app.object_replication_lineages(replica_id, recovery_epoch, source_bucket, target_bucket, created_at)
SELECT replica_id, recovery_epoch, source_bucket, target_bucket, created_at
FROM app.object_replication_target;

ALTER TABLE app.object_replication_target
    ADD FOREIGN KEY (replica_id, recovery_epoch, source_bucket, target_bucket)
        REFERENCES app.object_replication_lineages(replica_id, recovery_epoch, source_bucket, target_bucket);
ALTER TABLE app.object_replication_progress
    DROP CONSTRAINT object_replication_progress_replica_id_fkey,
    ADD FOREIGN KEY (replica_id) REFERENCES app.object_replication_lineages(replica_id);

ALTER TABLE app.object_replication_jobs
    DROP CONSTRAINT object_replication_jobs_replica_id_fkey,
    DROP CONSTRAINT object_replication_jobs_pkey,
    ADD PRIMARY KEY (replica_id, blob_id),
    ADD FOREIGN KEY (replica_id, recovery_epoch)
        REFERENCES app.object_replication_lineages(replica_id, recovery_epoch);
DROP INDEX app.object_replication_ready;
CREATE INDEX object_replication_ready
    ON app.object_replication_jobs(replica_id, owner_bucket, due_at, blob_id)
    WHERE state IN ('PENDING', 'RUNNING');

ALTER TABLE app.restore_storage
    ADD COLUMN successor_replica_id uuid REFERENCES app.object_replication_lineages(replica_id),
    ADD CHECK (successor_replica_id IS NULL OR
        (replica_id IS NOT NULL AND successor_replica_id <> replica_id AND replica_manifest_sha256 IS NOT NULL));

CREATE OR REPLACE FUNCTION app.queue_object_replication() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE active app.object_replication_target%ROWTYPE;
BEGIN
    IF NEW.state <> 'AVAILABLE' OR NEW.actual_bytes IS NULL OR NEW.actual_bytes <= 0
       OR NEW.sha256 IS NULL OR NEW.sha256 !~ '^[a-f0-9]{64}$'
       OR EXISTS (SELECT 1 FROM runtime.recovery_barrier WHERE singleton AND phase = 'RESTORING') THEN
        RETURN NEW;
    END IF;
    SELECT * INTO active FROM app.object_replication_target
        WHERE singleton AND recovery_epoch = NEW.recovery_epoch;
    IF NOT FOUND THEN
        RETURN NEW;
    END IF;
    IF EXISTS (
        SELECT 1 FROM app.object_replication_jobs j
        WHERE j.blob_id = NEW.id AND j.replica_id = active.replica_id
            AND (j.owner_id, j.recovery_epoch, j.object_key, j.bytes, j.sha256)
                IS DISTINCT FROM
                (NEW.owner_id, NEW.recovery_epoch, NEW.object_key, NEW.actual_bytes, NEW.sha256)
    ) THEN
        RAISE EXCEPTION 'confirmed replication source is immutable' USING ERRCODE = '23514';
    END IF;
    INSERT INTO app.object_replication_jobs(
        blob_id, owner_id, replica_id, recovery_epoch, object_key, bytes, sha256, mime
    )
    VALUES (NEW.id, NEW.owner_id, active.replica_id, NEW.recovery_epoch,
        NEW.object_key, NEW.actual_bytes, NEW.sha256, coalesce(nullif(NEW.mime, ''), 'application/octet-stream'))
    ON CONFLICT (replica_id, blob_id) DO UPDATE SET state = 'PENDING', due_at = clock_timestamp()
        WHERE app.object_replication_jobs.state = 'SKIPPED';
    RETURN NEW;
END;
$$;
REVOKE ALL ON app.object_replication_lineages FROM PUBLIC;
REVOKE ALL ON app.object_replication_lineages FROM mp_media_runtime;

CREATE FUNCTION app.keep_replication_history() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    RAISE EXCEPTION 'immutable object replication history' USING ERRCODE = '23514';
END;
$$;
CREATE TRIGGER replication_lineage_history BEFORE UPDATE OR DELETE
    ON app.object_replication_lineages FOR EACH ROW EXECUTE FUNCTION app.keep_replication_history();
CREATE TRIGGER replication_job_history BEFORE DELETE
    ON app.object_replication_jobs FOR EACH ROW EXECUTE FUNCTION app.keep_replication_history();
CREATE TRIGGER replication_progress_history BEFORE DELETE
    ON app.object_replication_progress FOR EACH ROW EXECUTE FUNCTION app.keep_replication_history();
REVOKE ALL ON FUNCTION app.keep_replication_history() FROM PUBLIC;
