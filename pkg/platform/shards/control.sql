-- This is a declared global authority, not a user bucket or a failover hint.
-- Only explicit deployment/migration credentials can declare or activate it.
CREATE TABLE runtime.control_placement (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    service text NOT NULL,
    control_shard text NOT NULL,
    recovery_epoch uuid NOT NULL,
    map_version bigint NOT NULL CHECK (map_version>0),
    catalogue_hash bytea NOT NULL CHECK (octet_length(catalogue_hash)=32),
    ready boolean NOT NULL DEFAULT false
);

CREATE FUNCTION runtime.require_control(
    requested_service text,
    requested_shard text,
    requested_epoch uuid,
    requested_version bigint,
    requested_commitment bytea
)
RETURNS void
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, runtime, app
AS $$
BEGIN
    PERFORM 1
    FROM runtime.control_placement AS placement
    CROSS JOIN runtime.shard_identity AS shard
    CROSS JOIN app.runtime_control AS control
    CROSS JOIN runtime.recovery_barrier AS barrier
    WHERE placement.singleton AND shard.singleton AND control.singleton AND barrier.singleton
        AND placement.ready
        AND placement.service=requested_service AND shard.service=requested_service
        AND placement.control_shard=requested_shard AND shard.shard_id=requested_shard
        AND placement.recovery_epoch=requested_epoch AND shard.recovery_epoch=requested_epoch
        AND control.recovery_epoch=requested_epoch AND NOT control.restore_required
        AND barrier.phase NOT IN ('FROZEN','RESTORING')
        AND placement.map_version=requested_version AND placement.catalogue_hash=requested_commitment
    FOR SHARE OF placement,shard,control,barrier;

    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='control_placement_unavailable';
    END IF;
END;
$$;
REVOKE ALL ON TABLE runtime.control_placement FROM PUBLIC;
REVOKE ALL ON FUNCTION runtime.require_control(text,text,uuid,bigint,bytea) FROM PUBLIC;
