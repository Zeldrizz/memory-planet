-- The control primary owns queue order and progress. Effect/actor receipts
-- remain on their respective owner primaries; no cross-database transaction.
CREATE TABLE app.quota_coordinator_genesis (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    recovery_epoch uuid NOT NULL,
    map_version bigint NOT NULL CHECK (map_version > 0),
    catalogue_hash bytea NOT NULL CHECK (octet_length(catalogue_hash) = 32),
    targets jsonb NOT NULL CHECK (jsonb_typeof(targets) = 'array' AND jsonb_array_length(targets) > 0)
);
CREATE TABLE app.quota_workflows (
    id uuid PRIMARY KEY,
    ordinal bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    actor_id uuid NOT NULL,
    binding_hash bytea NOT NULL CHECK (octet_length(binding_hash) = 32),
    parameters jsonb NOT NULL,
    recovery_epoch uuid NOT NULL,
    map_version bigint NOT NULL CHECK (map_version > 0),
    catalogue_hash bytea NOT NULL CHECK (octet_length(catalogue_hash) = 32),
    targets jsonb NOT NULL CHECK (jsonb_typeof(targets) = 'array' AND jsonb_array_length(targets) > 0),
    state text NOT NULL CHECK (state IN ('QUEUED','PROJECTING','TARGET','ACTOR','COMPLETE')),
    policy_version bigint CHECK (policy_version > 0),
    policy_limit bigint CHECK (policy_limit BETWEEN 0 AND 1125899906842624),
    next_target integer NOT NULL DEFAULT 0 CHECK (next_target >= 0 AND next_target <= jsonb_array_length(targets)),
    receipt jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((policy_version IS NULL) = (policy_limit IS NULL)),
    CHECK ((state IN ('ACTOR','COMPLETE')) = (receipt IS NOT NULL)),
    CHECK ((state = 'QUEUED') = (policy_version IS NULL))
);
CREATE INDEX quota_workflows_pending ON app.quota_workflows(ordinal) WHERE state <> 'COMPLETE';
CREATE TABLE app.quota_coordinator_state (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    active_id uuid REFERENCES app.quota_workflows(id),
    lease_token uuid,
    lease_until timestamptz,
    CHECK ((lease_token IS NULL) = (lease_until IS NULL)),
    CHECK (active_id IS NOT NULL OR lease_token IS NULL)
);
CREATE TABLE app.quota_projection_receipts (
    command_id uuid NOT NULL REFERENCES app.quota_workflows(id),
    shard_id text NOT NULL,
    version bigint NOT NULL CHECK (version > 0),
    limit_bytes bigint NOT NULL CHECK (limit_bytes BETWEEN 0 AND 1125899906842624),
    PRIMARY KEY (command_id,shard_id)
);
CREATE TABLE app.quota_override_receipts (
    command_id uuid PRIMARY KEY,
    actor_id uuid NOT NULL,
    owner_id uuid NOT NULL,
    binding_hash bytea NOT NULL CHECK (octet_length(binding_hash) = 32),
    parameters jsonb NOT NULL,
    recovery_epoch uuid NOT NULL,
    policy_version bigint NOT NULL CHECK (policy_version > 0),
    receipt jsonb NOT NULL
);

CREATE FUNCTION app.guard_quota_workflow() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog,app,runtime AS $$
DECLARE seed app.quota_coordinator_genesis%ROWTYPE;
BEGIN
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
CREATE TRIGGER quota_workflow_binding BEFORE INSERT OR UPDATE OR DELETE ON app.quota_workflows
    FOR EACH ROW EXECUTE FUNCTION app.guard_quota_workflow();
CREATE FUNCTION app.guard_quota_workflow_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'immutable quota workflow receipt' USING ERRCODE = '23514';
END;
$$;
CREATE TRIGGER quota_coordinator_genesis_binding BEFORE UPDATE OR DELETE ON app.quota_coordinator_genesis
    FOR EACH ROW EXECUTE FUNCTION app.guard_quota_workflow_receipt();
CREATE TRIGGER quota_projection_receipt_binding BEFORE UPDATE OR DELETE ON app.quota_projection_receipts
    FOR EACH ROW EXECUTE FUNCTION app.guard_quota_workflow_receipt();
CREATE TRIGGER quota_override_receipt_binding BEFORE UPDATE OR DELETE ON app.quota_override_receipts
    FOR EACH ROW EXECUTE FUNCTION app.guard_quota_workflow_receipt();
-- A completed actor result must not disappear or switch epoch through an
-- ordinary runtime write. Recovery requires its own verified adoption step.
CREATE TRIGGER quota_command_retention BEFORE DELETE OR UPDATE OF recovery_epoch,created_at ON app.quota_commands
    FOR EACH ROW EXECUTE FUNCTION app.guard_quota_workflow_receipt();
REVOKE ALL ON app.quota_coordinator_genesis,app.quota_coordinator_state,app.quota_workflows,
    app.quota_projection_receipts,app.quota_override_receipts FROM PUBLIC;
REVOKE ALL ON FUNCTION app.guard_quota_workflow(),app.guard_quota_workflow_receipt() FROM PUBLIC;
