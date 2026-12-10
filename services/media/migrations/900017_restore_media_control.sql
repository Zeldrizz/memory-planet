CREATE TABLE app.restore_media_control (
    restore_id uuid PRIMARY KEY,
    source_epoch uuid NOT NULL,
    target_epoch uuid NOT NULL,
    source_hash bytea NOT NULL CHECK (octet_length(source_hash) = 32),
    target_hash bytea NOT NULL CHECK (octet_length(target_hash) = 32),
    source_policy_version bigint NOT NULL CHECK (source_policy_version > 0),
    control_shard text NOT NULL,
    map_version bigint NOT NULL CHECK (map_version > 0),
    rebound_at timestamptz,
    CHECK (source_epoch <> target_epoch)
);
REVOKE ALL ON app.restore_media_control FROM PUBLIC, mp_media_runtime;

-- Only the migration login in the matching, replay-verified restore transaction
-- may move technical bindings. Application receipts and identities are unchanged.
CREATE FUNCTION app.media_control_rebind_allowed(
    prior uuid, destination uuid, prior_hash bytea DEFAULT NULL, destination_hash bytea DEFAULT NULL
) RETURNS boolean LANGUAGE sql STABLE SET search_path = pg_catalog, app, runtime AS $$
    SELECT session_user = 'mp_media_migration' AND current_user = 'mp_media_owner'
       AND EXISTS (
           SELECT 1 FROM app.restore_media_control r CROSS JOIN runtime.recovery_barrier b
           WHERE b.singleton AND b.phase = 'RESTORING' AND b.replay_verified_at IS NOT NULL
             AND r.restore_id = b.restore_id AND r.restore_id::text = current_setting('memoryplanet.restore_id',true)
             AND r.rebound_at IS NULL AND r.source_epoch = prior AND r.target_epoch = destination
             AND r.target_epoch = b.restore_epoch
             AND ((prior_hash IS NULL AND destination_hash IS NULL)
                 OR (r.source_hash = prior_hash AND r.target_hash = destination_hash))
       );
$$;
REVOKE ALL ON FUNCTION app.media_control_rebind_allowed(uuid,uuid,bytea,bytea) FROM PUBLIC;

CREATE OR REPLACE FUNCTION app.guard_quota_policy_genesis() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND (
        app.media_control_rebind_allowed(OLD.recovery_epoch,NEW.recovery_epoch,OLD.catalogue_hash,NEW.catalogue_hash)
        AND (to_jsonb(NEW) - '{recovery_epoch,catalogue_hash}'::text[]) =
            (to_jsonb(OLD) - '{recovery_epoch,catalogue_hash}'::text[])
    ) THEN
        RETURN NEW;
    END IF;
    IF TG_OP = 'DELETE' OR session_user <> 'mp_media_migration' THEN
        RAISE EXCEPTION 'immutable quota policy genesis' USING ERRCODE = '23514';
    END IF;
    IF (NEW.shard_id, NEW.control_shard, NEW.recovery_epoch, NEW.map_version,
        NEW.catalogue_hash, NEW.version, NEW.default_limit_bytes) IS DISTINCT FROM
       (OLD.shard_id, OLD.control_shard, OLD.recovery_epoch, OLD.map_version,
        OLD.catalogue_hash, OLD.version, OLD.default_limit_bytes)
       OR NOT NEW.ready OR OLD.ready THEN
        RAISE EXCEPTION 'immutable quota policy genesis' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION app.guard_quota_policy_revision() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND (
        app.media_control_rebind_allowed(OLD.recovery_epoch,NEW.recovery_epoch)
        AND to_jsonb(NEW) - 'recovery_epoch' = to_jsonb(OLD) - 'recovery_epoch'
    ) THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'immutable quota policy revision' USING ERRCODE = '23514';
END;
$$;

CREATE OR REPLACE FUNCTION app.guard_media_runtime_genesis() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND (
        app.media_control_rebind_allowed(OLD.recovery_epoch,NEW.recovery_epoch,OLD.catalogue_hash,NEW.catalogue_hash)
        AND (to_jsonb(NEW) - '{recovery_epoch,catalogue_hash}'::text[]) =
            (to_jsonb(OLD) - '{recovery_epoch,catalogue_hash}'::text[])
    ) THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'immutable Media runtime genesis' USING ERRCODE = '23514';
END;
$$;

CREATE OR REPLACE FUNCTION app.guard_quota_workflow() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog,app,runtime AS $$
DECLARE seed app.quota_coordinator_genesis%ROWTYPE;
BEGIN
    IF TG_OP = 'UPDATE' AND (
        OLD.state <> 'COMPLETE' AND app.media_control_rebind_allowed(OLD.recovery_epoch,NEW.recovery_epoch,OLD.catalogue_hash,NEW.catalogue_hash)
        AND (to_jsonb(NEW) - '{recovery_epoch,catalogue_hash}'::text[]) =
            (to_jsonb(OLD) - '{recovery_epoch,catalogue_hash}'::text[])
    ) THEN
        RETURN NEW;
    END IF;
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'immutable quota workflow' USING ERRCODE = '23514';
    END IF;
    SELECT * INTO seed FROM app.quota_coordinator_genesis WHERE singleton FOR SHARE;
    IF NOT FOUND OR (NEW.recovery_epoch,NEW.map_version,NEW.catalogue_hash,NEW.targets)
       IS DISTINCT FROM (seed.recovery_epoch,seed.map_version,seed.catalogue_hash,seed.targets) THEN
        RAISE EXCEPTION 'quota coordinator genesis unavailable' USING ERRCODE = '55000';
    END IF;
    PERFORM runtime.require_control('media',seed.targets->>(jsonb_array_length(seed.targets)-1),
        seed.recovery_epoch,seed.map_version,seed.catalogue_hash);
    IF TG_OP = 'UPDATE' THEN
        IF (NEW.id,NEW.ordinal,NEW.actor_id,NEW.binding_hash,NEW.parameters,NEW.recovery_epoch,
            NEW.map_version,NEW.catalogue_hash,NEW.targets,NEW.created_at) IS DISTINCT FROM
           (OLD.id,OLD.ordinal,OLD.actor_id,OLD.binding_hash,OLD.parameters,OLD.recovery_epoch,
            OLD.map_version,OLD.catalogue_hash,OLD.targets,OLD.created_at)
           OR (OLD.policy_version IS NOT NULL AND
               (NEW.policy_version,NEW.policy_limit) IS DISTINCT FROM (OLD.policy_version,OLD.policy_limit))
           OR (OLD.receipt IS NOT NULL AND NEW.receipt IS DISTINCT FROM OLD.receipt)
           OR NEW.next_target < OLD.next_target OR NEW.next_target > OLD.next_target + 1
           OR (OLD.state = 'COMPLETE' AND NEW IS DISTINCT FROM OLD)
           OR NOT (NEW.state = OLD.state
               OR (OLD.state = 'QUEUED' AND NEW.state IN ('PROJECTING','TARGET','ACTOR'))
               OR (OLD.state IN ('PROJECTING','TARGET') AND NEW.state = 'ACTOR')
               OR (OLD.state = 'ACTOR' AND NEW.state = 'COMPLETE')) THEN
            RAISE EXCEPTION 'immutable quota workflow binding or result' USING ERRCODE = '23514';
        END IF;
    ELSIF NEW.state <> 'QUEUED' OR NEW.policy_version IS NOT NULL OR NEW.next_target <> 0 THEN
        RAISE EXCEPTION 'quota workflow must start queued' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION app.guard_quota_workflow_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF session_user = 'mp_media_migration' AND TG_OP = 'UPDATE' THEN
        IF TG_TABLE_NAME = 'quota_coordinator_genesis' THEN
            IF app.media_control_rebind_allowed(
                OLD.recovery_epoch,NEW.recovery_epoch,OLD.catalogue_hash,NEW.catalogue_hash
            ) AND (to_jsonb(NEW) - '{recovery_epoch,catalogue_hash}'::text[]) =
                (to_jsonb(OLD) - '{recovery_epoch,catalogue_hash}'::text[]) THEN
                RETURN NEW;
            END IF;
        ELSIF app.media_control_rebind_allowed(OLD.recovery_epoch,NEW.recovery_epoch)
            AND to_jsonb(NEW) - 'recovery_epoch' = to_jsonb(OLD) - 'recovery_epoch' THEN
            RETURN NEW;
        END IF;
    END IF;
    RAISE EXCEPTION 'immutable quota workflow receipt' USING ERRCODE = '23514';
END;
$$;

CREATE OR REPLACE FUNCTION app.guard_archive_global_reservation() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,app,runtime AS $$
DECLARE
    placement runtime.control_placement%ROWTYPE;
    capacity_limit bigint;
    capacity_used bigint;
    delta bigint;
BEGIN
    IF TG_OP = 'UPDATE' AND (
        app.media_control_rebind_allowed(OLD.recovery_epoch,NEW.recovery_epoch)
        AND to_jsonb(NEW) - 'recovery_epoch' = to_jsonb(OLD) - 'recovery_epoch'
    ) THEN
        RETURN NEW;
    END IF;
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'immutable global archive reservation' USING ERRCODE='23514';
    END IF;
    SELECT * INTO placement FROM runtime.control_placement WHERE singleton;
    IF NOT FOUND OR current_setting('app.recovery_epoch',true) IS DISTINCT FROM NEW.recovery_epoch::text THEN
        RAISE EXCEPTION 'archive control unavailable' USING ERRCODE='55000';
    END IF;
    IF session_user='mp_media_migration' AND NOT placement.ready THEN
        -- Explicit service genesis/backfill runs before READY, never in runtime.
        PERFORM runtime.require_shard('media',placement.control_shard,NEW.recovery_epoch);
    ELSE
        PERFORM runtime.require_control('media',placement.control_shard,NEW.recovery_epoch,
            placement.map_version,placement.catalogue_hash);
    END IF;
    delta:=NEW.charged_bytes;
    IF TG_OP='UPDATE' THEN
        IF (NEW.id,NEW.owner_id,NEW.kind,NEW.generation,NEW.owner_generation,NEW.recovery_epoch,
            NEW.requested_bytes,NEW.created_at) IS DISTINCT FROM
           (OLD.id,OLD.owner_id,OLD.kind,OLD.generation,OLD.owner_generation,OLD.recovery_epoch,
            OLD.requested_bytes,OLD.created_at)
           OR (OLD.state='RELEASED' AND NEW IS DISTINCT FROM OLD)
           OR (OLD.state='CLOSING' AND NEW.state='HELD')
           OR (NEW.state<>'RELEASED' AND NEW.charged_bytes<>OLD.charged_bytes)
           OR (OLD.closed_generation IS NOT NULL AND NEW.closed_generation<OLD.closed_generation) THEN
            RAISE EXCEPTION 'immutable global archive reservation' USING ERRCODE='23514';
        END IF;
        delta:=NEW.charged_bytes-OLD.charged_bytes;
    END IF;
    SELECT limit_bytes,reserved_bytes INTO capacity_limit,capacity_used
        FROM app.archive_global_capacity WHERE singleton FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'archive capacity not initialized' USING ERRCODE='55000';
    END IF;
    IF delta>capacity_limit-capacity_used THEN
        RAISE EXCEPTION 'archive_capacity_exceeded' USING ERRCODE='P0001';
    END IF;
    UPDATE app.archive_global_capacity SET reserved_bytes=reserved_bytes+delta WHERE singleton;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION app.guard_archive_admission_binding() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF session_user = 'mp_media_migration' AND TG_OP = 'UPDATE' THEN
        IF app.media_control_rebind_allowed(OLD.recovery_epoch,NEW.recovery_epoch)
            AND (CASE TG_TABLE_NAME
                WHEN 'archive_admission_receipts' THEN
                    (to_jsonb(NEW) - '{recovery_epoch,grant_hash}'::text[]) =
                    (to_jsonb(OLD) - '{recovery_epoch,grant_hash}'::text[])
                ELSE to_jsonb(NEW) - 'recovery_epoch' = to_jsonb(OLD) - 'recovery_epoch'
            END) THEN
            RETURN NEW;
        END IF;
    END IF;
    IF TG_OP='DELETE' OR NEW IS DISTINCT FROM OLD THEN
        RAISE EXCEPTION 'immutable archive admission binding' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
