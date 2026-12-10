-- A target is installed explicitly by the migration operator on every primary.
-- Its ID is also the future RestoreID, so a warm copy needs no incident-time
-- rewrite of all object keys. Changing a target requires a new recovery plan.
CREATE TABLE app.object_replication_target (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    replica_id uuid NOT NULL UNIQUE,
    recovery_epoch uuid NOT NULL,
    source_bucket text NOT NULL,
    target_bucket text NOT NULL CHECK (target_bucket <> source_bucket),
    phase text NOT NULL CHECK (phase IN ('PREPARED', 'READY')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE app.object_replication_progress (
    replica_id uuid PRIMARY KEY REFERENCES app.object_replication_target(replica_id),
    after_id uuid,
    complete boolean NOT NULL DEFAULT false
);
CREATE TABLE app.object_replication_jobs (
    blob_id uuid PRIMARY KEY REFERENCES app.blob_objects(id),
    owner_id uuid NOT NULL REFERENCES app.storage_accounts(owner_id),
    owner_bucket integer GENERATED ALWAYS AS (runtime.owner_bucket(owner_id)) STORED,
    replica_id uuid NOT NULL REFERENCES app.object_replication_target(replica_id),
    recovery_epoch uuid NOT NULL,
    object_key text NOT NULL,
    bytes bigint NOT NULL CHECK (bytes > 0),
    sha256 text NOT NULL CHECK (sha256 ~ '^[a-f0-9]{64}$'),
    mime text NOT NULL,
    state text NOT NULL DEFAULT 'PENDING'
        CHECK (state IN ('PENDING', 'RUNNING', 'COPIED', 'SKIPPED')),
    due_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_token uuid,
    lease_until timestamptz,
    attempts bigint NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    version_id text,
    copied_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK ((state = 'RUNNING') = (lease_token IS NOT NULL)),
    CHECK ((state = 'RUNNING') = (lease_until IS NOT NULL)),
    CHECK ((state = 'COPIED') = (version_id IS NOT NULL)),
    CHECK ((state = 'COPIED') = (copied_at IS NOT NULL))
);
CREATE INDEX object_replication_ready
    ON app.object_replication_jobs(owner_bucket, due_at, blob_id)
    WHERE state IN ('PENDING', 'RUNNING');

CREATE FUNCTION app.queue_object_replication() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM runtime.recovery_barrier WHERE singleton AND phase = 'RESTORING') THEN
        RETURN NEW;
    END IF;
    IF NEW.state = 'AVAILABLE' AND NEW.actual_bytes > 0
       AND NEW.sha256 ~ '^[a-f0-9]{64}$' THEN
        IF EXISTS (
            SELECT 1 FROM app.object_replication_jobs j
            WHERE j.blob_id = NEW.id AND
                (j.owner_id, j.recovery_epoch, j.object_key, j.bytes, j.sha256)
                IS DISTINCT FROM
                (NEW.owner_id, NEW.recovery_epoch, NEW.object_key, NEW.actual_bytes, NEW.sha256)
        ) THEN
            RAISE EXCEPTION 'confirmed replication source is immutable' USING ERRCODE = '23514';
        END IF;
        INSERT INTO app.object_replication_jobs(
            blob_id, owner_id, replica_id, recovery_epoch, object_key, bytes, sha256, mime
        )
        SELECT NEW.id, NEW.owner_id, t.replica_id, NEW.recovery_epoch,
               NEW.object_key, NEW.actual_bytes, NEW.sha256,
               coalesce(nullif(NEW.mime, ''), 'application/octet-stream')
        FROM app.object_replication_target t
        WHERE t.singleton AND t.recovery_epoch = NEW.recovery_epoch
        ON CONFLICT (blob_id) DO UPDATE SET state = 'PENDING', due_at = clock_timestamp()
            WHERE app.object_replication_jobs.state = 'SKIPPED';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER object_replication_enqueue
    AFTER INSERT OR UPDATE OF state, actual_bytes, sha256 ON app.blob_objects
    FOR EACH ROW EXECUTE FUNCTION app.queue_object_replication();
REVOKE ALL ON FUNCTION app.queue_object_replication() FROM PUBLIC;

CREATE FUNCTION app.guard_replication_job() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF (NEW.blob_id, NEW.owner_id, NEW.replica_id, NEW.recovery_epoch,
        NEW.object_key, NEW.bytes, NEW.sha256, NEW.mime, NEW.created_at)
       IS DISTINCT FROM
       (OLD.blob_id, OLD.owner_id, OLD.replica_id, OLD.recovery_epoch,
        OLD.object_key, OLD.bytes, OLD.sha256, OLD.mime, OLD.created_at) THEN
        RAISE EXCEPTION 'immutable object replication binding' USING ERRCODE = '23514';
    END IF;
    IF OLD.state = 'COPIED' AND NEW IS DISTINCT FROM OLD THEN
        RAISE EXCEPTION 'terminal object replication receipt' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER object_replication_job_binding BEFORE UPDATE
    ON app.object_replication_jobs FOR EACH ROW EXECUTE FUNCTION app.guard_replication_job();
REVOKE ALL ON FUNCTION app.guard_replication_job() FROM PUBLIC;

CREATE FUNCTION app.guard_replication_progress() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF NEW.replica_id <> OLD.replica_id OR OLD.complete AND NOT NEW.complete
       OR OLD.after_id IS NOT NULL AND (NEW.after_id IS NULL OR NEW.after_id < OLD.after_id) THEN
        RAISE EXCEPTION 'object replication seed cannot move backwards' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER object_replication_progress_binding BEFORE UPDATE
    ON app.object_replication_progress FOR EACH ROW EXECUTE FUNCTION app.guard_replication_progress();
REVOKE ALL ON FUNCTION app.guard_replication_progress() FROM PUBLIC;
