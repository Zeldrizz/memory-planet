-- Policy history is small control data. Existing accounts keep their exact
-- quota/usage versions; NULL refers to the verified pre-projection policy.
ALTER TABLE app.storage_accounts ADD COLUMN policy_applied_version bigint;
-- Existing rows receive NULL by definition. NOT VALID avoids scanning the
-- complete account table while holding the migration lock; new writes are
-- still checked, and materialization verifies the retained lineage on use.
ALTER TABLE app.storage_accounts ADD CONSTRAINT storage_accounts_policy_applied_positive
    CHECK (policy_applied_version > 0) NOT VALID;

CREATE TABLE app.quota_policy_genesis (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    shard_id text NOT NULL,
    control_shard text NOT NULL,
    recovery_epoch uuid NOT NULL,
    map_version bigint NOT NULL CHECK (map_version > 0),
    catalogue_hash bytea NOT NULL CHECK (octet_length(catalogue_hash) = 32),
    version bigint NOT NULL CHECK (version > 0),
    default_limit_bytes bigint NOT NULL CHECK (default_limit_bytes BETWEEN 0 AND 1125899906842624),
    ready boolean NOT NULL DEFAULT false
);
CREATE TABLE app.quota_policy_revisions (
    version bigint PRIMARY KEY CHECK (version > 0),
    command_id uuid NOT NULL UNIQUE,
    binding_hash bytea NOT NULL CHECK (octet_length(binding_hash) = 32),
    default_limit_bytes bigint NOT NULL CHECK (default_limit_bytes BETWEEN 0 AND 1125899906842624),
    reset_overrides boolean NOT NULL,
    recovery_epoch uuid NOT NULL
);
CREATE INDEX quota_policy_override_resets ON app.quota_policy_revisions (version)
    WHERE reset_overrides;

CREATE FUNCTION app.guard_quota_policy_genesis() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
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
CREATE TRIGGER quota_policy_genesis_binding BEFORE UPDATE OR DELETE ON app.quota_policy_genesis
    FOR EACH ROW EXECUTE FUNCTION app.guard_quota_policy_genesis();

CREATE FUNCTION app.guard_quota_policy_revision() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'immutable quota policy revision' USING ERRCODE = '23514';
END;
$$;
CREATE TRIGGER quota_policy_revision_binding BEFORE UPDATE OR DELETE ON app.quota_policy_revisions
    FOR EACH ROW EXECUTE FUNCTION app.guard_quota_policy_revision();

CREATE FUNCTION app.guard_storage_policy_projection() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, app AS $$
DECLARE seed app.quota_policy_genesis%ROWTYPE;
BEGIN
    SELECT * INTO seed FROM app.quota_policy_genesis WHERE singleton;
    IF NOT FOUND THEN
        IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
        RETURN NEW;
    END IF;
    IF TG_OP = 'DELETE' OR OLD.version = 9223372036854775807
       OR NEW.version <> OLD.version + 1
       OR NOT EXISTS (
            SELECT 1 FROM app.quota_policy_revisions AS revision
            WHERE revision.version = NEW.version
              AND revision.default_limit_bytes = NEW.default_limit_bytes
              AND revision.recovery_epoch = seed.recovery_epoch
       ) THEN
        RAISE EXCEPTION 'quota policy projection required' USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER storage_policy_projection BEFORE UPDATE OR DELETE ON app.storage_policy
    FOR EACH ROW EXECUTE FUNCTION app.guard_storage_policy_projection();

-- A projected read pins shard identity before any policy/account row lock.
-- The uninitialized path is retained for explicit pre-genesis migration only;
-- routed application readiness must require the quota feature's own genesis.
CREATE FUNCTION app.current_quota_policy()
RETURNS TABLE (default_limit_bytes bigint, version bigint, genesis_version bigint)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, app, runtime AS $$
DECLARE
    seed app.quota_policy_genesis%ROWTYPE;
    head app.storage_policy%ROWTYPE;
BEGIN
    SELECT * INTO seed FROM app.quota_policy_genesis WHERE singleton;
    IF NOT FOUND THEN
        RETURN QUERY SELECT policy.default_limit_bytes, policy.version, NULL::bigint
            FROM app.storage_policy AS policy WHERE policy.singleton FOR SHARE;
        -- Genesis may have committed while the legacy policy lock was waiting.
        -- Abort rather than stamp a newly provisioned account with a NULL marker.
        IF EXISTS (SELECT 1 FROM app.quota_policy_genesis WHERE singleton) THEN
            RAISE EXCEPTION 'quota policy genesis changed' USING ERRCODE = '55000';
        END IF;
        RETURN;
    END IF;
    IF current_setting('app.recovery_epoch', true) IS DISTINCT FROM seed.recovery_epoch::text THEN
        RAISE EXCEPTION 'quota policy epoch unavailable' USING ERRCODE = '55000';
    END IF;
    PERFORM runtime.require_shard('media', seed.shard_id, seed.recovery_epoch);
    -- Keep the exact declaration pinned through the caller's COMMIT. A plain
    -- snapshot check would let an operator change placement after validation.
    PERFORM 1 FROM runtime.control_placement AS placement
        WHERE placement.singleton AND placement.service = 'media'
          AND placement.control_shard = seed.control_shard
          AND placement.recovery_epoch = seed.recovery_epoch
          AND placement.map_version = seed.map_version
          AND placement.catalogue_hash = seed.catalogue_hash
        FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'quota policy placement unavailable' USING ERRCODE = '55000';
    END IF;
    SELECT * INTO head FROM app.storage_policy WHERE singleton;
    IF NOT FOUND OR head.version < seed.version
       OR (head.version = seed.version AND head.default_limit_bytes <> seed.default_limit_bytes)
       OR (head.version > seed.version AND NOT EXISTS (
            SELECT 1 FROM app.quota_policy_revisions AS revision
            WHERE revision.version = head.version
              AND revision.default_limit_bytes = head.default_limit_bytes
              AND revision.recovery_epoch = seed.recovery_epoch
       )) THEN
        RAISE EXCEPTION 'quota policy lineage unavailable' USING ERRCODE = '55000';
    END IF;
    RETURN QUERY SELECT head.default_limit_bytes, head.version, seed.version;
END;
$$;

-- Normal transactions already hold identity SHARE. Only a projector upgrades
-- it. A losing projector must leave immediately: waiting on a second advisory
-- lock while holding SHARE would deadlock the winner's lock upgrade.
CREATE FUNCTION app.apply_quota_policy_projection(
    requested_version bigint,
    requested_command uuid,
    requested_hash bytea,
    requested_limit bigint,
    requested_reset boolean,
    can_create boolean
) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, app, runtime AS $$
DECLARE
    seed app.quota_policy_genesis%ROWTYPE;
    head app.storage_policy%ROWTYPE;
    retained app.quota_policy_revisions%ROWTYPE;
BEGIN
    IF requested_version IS NULL OR requested_version < 1 OR requested_command IS NULL
       OR requested_command = '00000000-0000-0000-0000-000000000000'::uuid
       OR requested_hash IS NULL OR octet_length(requested_hash) <> 32
       OR requested_limit IS NULL OR requested_limit NOT BETWEEN 0 AND 1125899906842624
       OR requested_reset IS NULL OR can_create IS NULL THEN
        RAISE EXCEPTION 'invalid quota policy projection' USING ERRCODE = '23514';
    END IF;
    IF NOT pg_try_advisory_xact_lock(hashtextextended('memoryplanet/media-quota-policy', 0)) THEN
        RAISE EXCEPTION 'quota policy projection busy' USING ERRCODE = '55000';
    END IF;
    SELECT * INTO seed FROM app.quota_policy_genesis WHERE singleton;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'quota policy genesis unavailable' USING ERRCODE = '55000';
    END IF;
    PERFORM runtime.require_shard('media', seed.shard_id, seed.recovery_epoch);
    PERFORM 1 FROM runtime.shard_identity
        WHERE singleton AND service = 'media' AND shard_id = seed.shard_id
          AND recovery_epoch = seed.recovery_epoch FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'quota policy shard unavailable' USING ERRCODE = '55000';
    END IF;
    -- This also verifies epoch, placement and the retained policy head.
    PERFORM * FROM app.current_quota_policy();
    SELECT * INTO head FROM app.storage_policy WHERE singleton;
    SELECT * INTO retained FROM app.quota_policy_revisions WHERE version = requested_version;
    IF FOUND THEN
        IF (retained.command_id, retained.binding_hash, retained.default_limit_bytes,
            retained.reset_overrides, retained.recovery_epoch) IS DISTINCT FROM
           (requested_command, requested_hash, requested_limit, requested_reset, seed.recovery_epoch) THEN
            RAISE EXCEPTION 'conflicting quota policy projection' USING ERRCODE = '23514';
        END IF;
        RETURN;
    END IF;
    IF NOT can_create OR head.version = 9223372036854775807 OR requested_version <> head.version + 1
       OR EXISTS (SELECT 1 FROM app.quota_policy_revisions WHERE command_id = requested_command) THEN
        RAISE EXCEPTION 'quota policy sequence conflict' USING ERRCODE = '23514';
    END IF;
    INSERT INTO app.quota_policy_revisions
        (version, command_id, binding_hash, default_limit_bytes, reset_overrides, recovery_epoch)
        VALUES (requested_version, requested_command, requested_hash, requested_limit, requested_reset, seed.recovery_epoch);
    UPDATE app.storage_policy SET default_limit_bytes = requested_limit, version = requested_version WHERE singleton;
END;
$$;

CREATE FUNCTION app.materialize_quota_accounts(requested_owners uuid[]) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, app AS $$
DECLARE
    policy record;
    account app.storage_accounts%ROWTYPE;
    requested_owner uuid;
    applied bigint;
    first_reset bigint;
    changes bigint;
BEGIN
    IF coalesce(cardinality(requested_owners), 0) NOT BETWEEN 1 AND 50
       OR array_position(requested_owners, NULL::uuid) IS NOT NULL THEN
        RAISE EXCEPTION 'invalid quota account batch' USING ERRCODE = '23514';
    END IF;
    -- Pre-genesis roots already pin identity through the shard SDK. Genesis
    -- obtains the incompatible lock before publication; no legacy policy lock
    -- is added here, which would invert existing account/cleanup lock orders.
    IF NOT EXISTS (SELECT 1 FROM app.quota_policy_genesis WHERE singleton) THEN RETURN; END IF;
    SELECT * INTO STRICT policy FROM app.current_quota_policy();
    IF policy.genesis_version IS NULL THEN RETURN; END IF;
    FOR requested_owner IN SELECT DISTINCT id FROM unnest(requested_owners) AS owners(id) ORDER BY id
    LOOP
        SELECT * INTO account FROM app.storage_accounts WHERE owner_id = requested_owner FOR UPDATE;
        IF NOT FOUND OR account.tombstoned THEN CONTINUE; END IF;
        applied := coalesce(account.policy_applied_version, policy.genesis_version);
        IF applied < policy.genesis_version OR applied > policy.version THEN
            RAISE EXCEPTION 'quota account lineage unavailable' USING ERRCODE = '55000';
        END IF;
        IF applied = policy.version THEN
            IF account.limit_bytes IS DISTINCT FROM coalesce(account.override_bytes, policy.default_limit_bytes) THEN
                RAISE EXCEPTION 'quota account limit differs from its policy' USING ERRCODE = '55000';
            END IF;
            CONTINUE;
        END IF;
        changes := policy.version - applied;
        IF account.override_bytes IS NOT NULL THEN
            SELECT min(revision.version) INTO first_reset FROM app.quota_policy_revisions AS revision
                WHERE revision.reset_overrides AND revision.version > applied AND revision.version <= policy.version;
            IF first_reset IS NULL THEN
                UPDATE app.storage_accounts SET policy_applied_version = policy.version WHERE owner_id = requested_owner;
                CONTINUE;
            END IF;
            changes := policy.version - first_reset + 1;
        END IF;
        IF changes > 9223372036854775807 - account.version THEN
            RAISE EXCEPTION 'quota account version exhausted' USING ERRCODE = '55000';
        END IF;
        UPDATE app.storage_accounts SET limit_bytes = policy.default_limit_bytes, override_bytes = NULL,
            version = version + changes, policy_applied_version = policy.version, updated_at = now()
            WHERE owner_id = requested_owner;
    END LOOP;
END;
$$;

REVOKE ALL ON app.quota_policy_genesis, app.quota_policy_revisions FROM PUBLIC;
REVOKE ALL ON FUNCTION app.guard_quota_policy_genesis(), app.guard_quota_policy_revision(),
    app.guard_storage_policy_projection(), app.current_quota_policy(),
    app.apply_quota_policy_projection(bigint,uuid,bytea,bigint,boolean,boolean), app.materialize_quota_accounts(uuid[]) FROM PUBLIC;
