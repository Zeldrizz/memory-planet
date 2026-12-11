-- Only deployment credentials can seal a verified feature set. Runtime reads
-- it through the fixed guard; it cannot create, amend or delete an activation.
CREATE TABLE app.media_runtime_genesis (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    shard_id text NOT NULL,
    control_shard text NOT NULL,
    recovery_epoch uuid NOT NULL,
    map_version bigint NOT NULL CHECK (map_version > 0),
    catalogue_hash bytea NOT NULL CHECK (octet_length(catalogue_hash) = 32),
    policy_version bigint NOT NULL CHECK (policy_version > 0),
    policy_limit bigint NOT NULL CHECK (policy_limit BETWEEN 0 AND 1125899906842624),
    archive_capacity bigint NOT NULL CHECK (archive_capacity > 0)
);
CREATE FUNCTION app.guard_media_runtime_genesis() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'immutable Media runtime genesis' USING ERRCODE = '23514';
END;
$$;
CREATE TRIGGER media_runtime_genesis_binding BEFORE UPDATE OR DELETE ON app.media_runtime_genesis
    FOR EACH ROW EXECUTE FUNCTION app.guard_media_runtime_genesis();

CREATE FUNCTION app.require_media_runtime(
    expected_shard text,
    expected_control text,
    expected_epoch uuid,
    expected_version bigint,
    expected_digest bytea
) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog,app,runtime AS $$
DECLARE
    activation app.media_runtime_genesis%ROWTYPE;
    ready_epoch uuid;
    restoring boolean;
BEGIN
    IF current_setting('app.recovery_epoch',true) IS DISTINCT FROM expected_epoch::text THEN
        RAISE EXCEPTION 'Media runtime epoch unavailable' USING ERRCODE = '55000';
    END IF;
    PERFORM runtime.require_shard('media',expected_shard,expected_epoch);
    SELECT * INTO activation FROM app.media_runtime_genesis WHERE singleton FOR SHARE;
    IF NOT FOUND OR (activation.shard_id,activation.control_shard,activation.recovery_epoch,
        activation.map_version,activation.catalogue_hash) IS DISTINCT FROM
        (expected_shard,expected_control,expected_epoch,expected_version,expected_digest) THEN
        RAISE EXCEPTION 'Media runtime activation unavailable' USING ERRCODE = '55000';
    END IF;
    PERFORM 1 FROM app.quota_policy_genesis seed WHERE singleton
        AND (seed.shard_id,seed.control_shard,seed.recovery_epoch,seed.map_version,seed.catalogue_hash,
             seed.version,seed.default_limit_bytes) IS NOT DISTINCT FROM
            (expected_shard,expected_control,expected_epoch,expected_version,expected_digest,
             activation.policy_version,activation.policy_limit)
        AND seed.ready=(expected_shard=expected_control) FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Media runtime policy genesis unavailable' USING ERRCODE = '55000';
    END IF;
    -- This validates the current local projection and pins its declaration.
    -- A healthy non-control primary never needs a connection to control here.
    PERFORM * FROM app.current_quota_policy();
    SELECT recovery_epoch,restore_required INTO ready_epoch,restoring
        FROM app.runtime_control WHERE singleton FOR SHARE;
    IF NOT FOUND OR restoring OR ready_epoch IS DISTINCT FROM expected_epoch THEN
        RAISE EXCEPTION 'Media runtime recovery barrier unavailable' USING ERRCODE = '55000';
    END IF;
    IF expected_shard=expected_control THEN
        PERFORM runtime.require_control('media',expected_control,expected_epoch,expected_version,expected_digest);
        -- Mutable counters/leases are deliberately not row-share-locked here:
        -- their operations acquire UPDATE locks later in this same root.
        IF NOT EXISTS(SELECT 1 FROM app.archive_global_capacity WHERE singleton AND limit_bytes=activation.archive_capacity)
           OR NOT EXISTS(SELECT 1 FROM app.archive_capacity_reconciliation WHERE singleton)
           OR NOT EXISTS(SELECT 1 FROM app.quota_coordinator_genesis WHERE singleton
               AND recovery_epoch=expected_epoch AND map_version=expected_version AND catalogue_hash=expected_digest
               AND targets->>(jsonb_array_length(targets)-1)=expected_control)
           OR NOT EXISTS(SELECT 1 FROM app.quota_coordinator_state WHERE singleton) THEN
            RAISE EXCEPTION 'Media runtime control features unavailable' USING ERRCODE = '55000';
        END IF;
    END IF;
END;
$$;
REVOKE ALL ON app.media_runtime_genesis FROM PUBLIC;
REVOKE ALL ON FUNCTION app.guard_media_runtime_genesis(),
    app.require_media_runtime(text,text,uuid,bigint,bytea) FROM PUBLIC;
