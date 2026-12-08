-- A first placement is not evidence that login indices and journals are ready.
-- Only a separately authenticated migration process may seal a fresh genesis.
CREATE TABLE runtime.identity_bootstrap (
    recovery_epoch uuid PRIMARY KEY CHECK(recovery_epoch<>'00000000-0000-0000-0000-000000000000'),
    bootstrap_id uuid NOT NULL UNIQUE CHECK(bootstrap_id<>'00000000-0000-0000-0000-000000000000'),
    protocol integer NOT NULL CHECK(protocol=1),
    catalog_digest bytea NOT NULL CHECK(octet_length(catalog_digest)=32),
    manifest_digest bytea NOT NULL CHECK(octet_length(manifest_digest)=32),
    state text NOT NULL CHECK(state IN ('PREPARED','READY')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    ready_at timestamptz,
    CHECK((state='PREPARED' AND ready_at IS NULL) OR (state='READY' AND ready_at IS NOT NULL))
);

CREATE FUNCTION runtime.guard_identity_bootstrap() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'immutable identity bootstrap' USING ERRCODE='23514';
    END IF;
    IF (NEW.recovery_epoch,NEW.bootstrap_id,NEW.protocol,NEW.catalog_digest,NEW.manifest_digest,NEW.created_at)
       IS DISTINCT FROM (OLD.recovery_epoch,OLD.bootstrap_id,OLD.protocol,OLD.catalog_digest,OLD.manifest_digest,OLD.created_at)
       OR OLD.state='READY' OR NEW.state<>'READY' THEN
        RAISE EXCEPTION 'immutable identity bootstrap' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
REVOKE ALL ON FUNCTION runtime.guard_identity_bootstrap() FROM PUBLIC;
CREATE TRIGGER identity_bootstrap_monotonic BEFORE UPDATE OR DELETE ON runtime.identity_bootstrap
    FOR EACH ROW EXECUTE FUNCTION runtime.guard_identity_bootstrap();

CREATE FUNCTION runtime.require_identity_bootstrap() RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,runtime AS $$
BEGIN
    PERFORM 1 FROM runtime.identity_bootstrap
      WHERE recovery_epoch=NULLIF(current_setting('app.recovery_epoch',true),'')::uuid
        AND protocol=1 AND state='READY' AND ready_at IS NOT NULL FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'identity_bootstrap_unavailable' USING ERRCODE='55000';
    END IF;
END;
$$;
REVOKE ALL ON FUNCTION runtime.require_identity_bootstrap() FROM PUBLIC;

ALTER FUNCTION runtime.require_bucket(integer,text,text,bigint,uuid) RENAME TO require_unbootstrapped_bucket;
REVOKE ALL ON FUNCTION runtime.require_unbootstrapped_bucket(integer,text,text,bigint,uuid) FROM PUBLIC,mp_identity_runtime;
CREATE FUNCTION runtime.require_bucket(
    requested_bucket integer,requested_service text,requested_shard text,
    requested_generation bigint,requested_epoch uuid
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,runtime AS $$
BEGIN
    PERFORM runtime.require_unbootstrapped_bucket(requested_bucket,requested_service,requested_shard,requested_generation,requested_epoch);
    PERFORM runtime.require_identity_bootstrap();
END;
$$;
REVOKE ALL ON FUNCTION runtime.require_bucket(integer,text,text,bigint,uuid) FROM PUBLIC;

ALTER FUNCTION runtime.require_shard(text,text,uuid) RENAME TO require_unbootstrapped_shard;
REVOKE ALL ON FUNCTION runtime.require_unbootstrapped_shard(text,text,uuid) FROM PUBLIC,mp_identity_runtime;
CREATE FUNCTION runtime.require_shard(requested_service text,requested_shard text,requested_epoch uuid)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,runtime AS $$
BEGIN
    PERFORM runtime.require_unbootstrapped_shard(requested_service,requested_shard,requested_epoch);
    PERFORM runtime.require_identity_bootstrap();
END;
$$;
REVOKE ALL ON FUNCTION runtime.require_shard(text,text,uuid) FROM PUBLIC;
