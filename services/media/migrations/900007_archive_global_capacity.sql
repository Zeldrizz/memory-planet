-- One control-primary ledger accounts for the complete deployment. Owner
-- primaries retain only the immutable admission copied from that ledger.
CREATE TABLE app.archive_global_capacity (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    limit_bytes bigint NOT NULL CHECK(limit_bytes>0),
    reserved_bytes bigint NOT NULL DEFAULT 0 CHECK(reserved_bytes>=0 AND reserved_bytes<=limit_bytes)
);
CREATE TABLE app.archive_global_reservations (
    id uuid PRIMARY KEY,
    owner_id uuid NOT NULL,
    kind text NOT NULL CHECK(kind IN ('IMPORT','EXPORT')),
    generation bigint NOT NULL CHECK(generation>0),
    owner_generation bigint NOT NULL CHECK(owner_generation>0),
    recovery_epoch uuid NOT NULL,
    requested_bytes bigint NOT NULL CHECK(requested_bytes BETWEEN 0 AND 34359738368),
    charged_bytes bigint NOT NULL CHECK(charged_bytes BETWEEN 0 AND requested_bytes),
    state text NOT NULL CHECK(state IN ('HELD','CLOSING','RELEASED')),
    closed_generation bigint,
    created_at timestamptz NOT NULL DEFAULT now(),
    CHECK((state='HELD' AND requested_bytes>0 AND closed_generation IS NULL)
        OR (state IN ('CLOSING','RELEASED') AND closed_generation IS NOT NULL AND closed_generation>=generation)),
    CHECK(state<>'RELEASED' OR charged_bytes=0),
    CHECK(state<>'HELD' OR charged_bytes=requested_bytes)
);
CREATE INDEX archive_global_pending ON app.archive_global_reservations(id) WHERE state<>'RELEASED';
-- A progress lease never authorizes release of storage. It only prevents
-- replicas from repeatedly visiting the first page of pending permits.
CREATE TABLE app.archive_capacity_reconciliation (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    cursor_id uuid,
    lease_token uuid,
    lease_until timestamptz,
    leased_through uuid,
    CHECK((lease_token IS NULL AND lease_until IS NULL AND leased_through IS NULL)
        OR (lease_token IS NOT NULL AND lease_until IS NOT NULL AND leased_through IS NOT NULL))
);
CREATE TABLE app.archive_admission_receipts (
    id uuid PRIMARY KEY,
    owner_id uuid NOT NULL,
    kind text NOT NULL CHECK(kind IN ('IMPORT','EXPORT')),
    generation bigint NOT NULL CHECK(generation>0),
    owner_generation bigint NOT NULL CHECK(owner_generation>0),
    recovery_epoch uuid NOT NULL,
    requested_bytes bigint NOT NULL CHECK(requested_bytes BETWEEN 1 AND 34359738368),
    grant_hash bytea NOT NULL CHECK(octet_length(grant_hash)=32)
);
CREATE TABLE app.archive_absence_fences (
    id uuid PRIMARY KEY,
    owner_id uuid NOT NULL,
    kind text NOT NULL CHECK(kind IN ('IMPORT','EXPORT')),
    generation bigint NOT NULL CHECK(generation>0),
    owner_generation bigint NOT NULL CHECK(owner_generation>0),
    recovery_epoch uuid NOT NULL
);

CREATE FUNCTION app.guard_archive_global_reservation() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,app,runtime AS $$
DECLARE
    placement runtime.control_placement%ROWTYPE;
    capacity_limit bigint;
    capacity_used bigint;
    delta bigint;
BEGIN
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
CREATE TRIGGER archive_global_reservation_binding BEFORE INSERT OR UPDATE OR DELETE ON app.archive_global_reservations
    FOR EACH ROW EXECUTE FUNCTION app.guard_archive_global_reservation();

CREATE FUNCTION app.guard_archive_admission_binding() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' OR NEW IS DISTINCT FROM OLD THEN
        RAISE EXCEPTION 'immutable archive admission binding' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER archive_admission_binding BEFORE UPDATE OR DELETE ON app.archive_admission_receipts
    FOR EACH ROW EXECUTE FUNCTION app.guard_archive_admission_binding();
CREATE TRIGGER archive_absence_binding BEFORE UPDATE OR DELETE ON app.archive_absence_fences
    FOR EACH ROW EXECUTE FUNCTION app.guard_archive_admission_binding();

CREATE FUNCTION app.require_archive_owner_admission() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,app,runtime AS $$
BEGIN
    IF EXISTS(SELECT 1 FROM app.archive_absence_fences WHERE id=NEW.id) THEN
        RAISE EXCEPTION 'closed archive workflow' USING ERRCODE='23514';
    END IF;
    IF NEW.state='ACTIVE' AND EXISTS(SELECT 1 FROM runtime.control_placement WHERE singleton)
       AND NOT EXISTS(SELECT 1 FROM app.archive_admission_receipts receipt
           WHERE receipt.id=NEW.id AND receipt.owner_id=NEW.owner_id AND receipt.kind=NEW.kind
             AND receipt.generation=NEW.generation AND receipt.owner_generation=NEW.owner_generation
             AND receipt.recovery_epoch=NEW.recovery_epoch AND receipt.requested_bytes=NEW.requested_bytes) THEN
        RAISE EXCEPTION 'global archive admission required' USING ERRCODE='55000';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER archive_owner_admission BEFORE INSERT ON app.archive_workflows
    FOR EACH ROW EXECUTE FUNCTION app.require_archive_owner_admission();
REVOKE ALL ON FUNCTION app.guard_archive_global_reservation(),app.guard_archive_admission_binding(),
    app.require_archive_owner_admission() FROM PUBLIC;
