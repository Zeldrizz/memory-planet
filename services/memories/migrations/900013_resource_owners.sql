-- Historical links carry a resource UUID but no owner. The directory is
-- distributed by that UUID. Its output is a routing hint and grants no ACL.
CREATE TABLE app.resource_owners (
    kind text NOT NULL CHECK (kind IN ('memory','collection','asset')),
    resource_id uuid NOT NULL,
    owner_id uuid,
    PRIMARY KEY (kind,resource_id)
);

-- The work follows the authority for the resource. Removing an entry
-- replaces the owner with a terminal marker on the directory shard.
CREATE TABLE app.resource_owner_work (
    kind text NOT NULL CHECK (kind IN ('memory','collection','asset')),
    resource_id uuid NOT NULL,
    owner_id uuid NOT NULL,
    owner_bucket integer GENERATED ALWAYS AS (runtime.owner_bucket(owner_id)) STORED,
    removed boolean NOT NULL,
    next_attempt timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_token uuid,
    PRIMARY KEY (kind,resource_id)
);

CREATE INDEX resource_owner_work_due
    ON app.resource_owner_work(owner_bucket,next_attempt,kind,resource_id);

CREATE FUNCTION app.queue_resource_owner() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
DECLARE
    gone boolean := TG_OP = 'DELETE';
    was_gone boolean := false;
    item_id uuid;
    owner uuid;
BEGIN
    IF TG_OP = 'DELETE' THEN
        item_id := OLD.id;
        owner := OLD.owner_id;
    ELSE
        item_id := NEW.id;
        owner := NEW.owner_id;
        IF TG_ARGV[0] = 'memory' THEN
            gone := NEW.state IN ('PURGING','PURGED');
        ELSIF TG_ARGV[0] = 'asset' THEN
            gone := NEW.terminal OR NEW.state IN ('CANCELLED','PURGING','PURGED');
        END IF;
        IF TG_OP = 'INSERT' AND current_user <> 'mp_memories_runtime' THEN
            -- Offline copying builds the directory in bulk from the frozen source.
            RETURN NULL;
        END IF;
    END IF;

    IF TG_OP = 'UPDATE' THEN
        IF NEW.owner_id IS DISTINCT FROM OLD.owner_id OR NEW.id IS DISTINCT FROM OLD.id THEN
            RAISE EXCEPTION 'immutable public resource identity' USING ERRCODE='23514';
        END IF;
        IF TG_ARGV[0] = 'memory' THEN
            was_gone := OLD.state IN ('PURGING','PURGED');
        ELSIF TG_ARGV[0] = 'asset' THEN
            was_gone := OLD.terminal OR OLD.state IN ('CANCELLED','PURGING','PURGED');
        END IF;
        IF NOT gone OR was_gone THEN
            RETURN NULL;
        END IF;
    END IF;

    INSERT INTO app.resource_owner_work AS work (kind,resource_id,owner_id,removed)
    VALUES (TG_ARGV[0],item_id,owner,gone)
    ON CONFLICT (kind,resource_id) DO UPDATE
    SET removed=true, next_attempt=clock_timestamp(), lease_token=NULL
    WHERE EXCLUDED.removed AND NOT work.removed AND work.owner_id=EXCLUDED.owner_id;
    RETURN NULL;
END;
$$;

REVOKE ALL ON FUNCTION app.queue_resource_owner() FROM PUBLIC;

CREATE TRIGGER memory_resource_owner
    AFTER INSERT OR UPDATE OF id,owner_id,state OR DELETE ON app.memories
    FOR EACH ROW EXECUTE FUNCTION app.queue_resource_owner('memory');

CREATE TRIGGER collection_resource_owner
    AFTER INSERT OR UPDATE OF id,owner_id OR DELETE ON app.collections
    FOR EACH ROW EXECUTE FUNCTION app.queue_resource_owner('collection');

CREATE TRIGGER asset_resource_owner
    AFTER INSERT OR UPDATE OF id,owner_id,state,terminal OR DELETE ON app.attachment_slots
    FOR EACH ROW EXECUTE FUNCTION app.queue_resource_owner('asset');
