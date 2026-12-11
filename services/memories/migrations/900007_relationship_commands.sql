-- A public command binding remains stable across retries. A transient failure
-- may require a new 2PC attempt, only after every old participant is abort-fenced.
CREATE TABLE app.relationship_commands (
    id uuid PRIMARY KEY,
    actor_id uuid NOT NULL REFERENCES app.subjects(id),
    owner_bucket integer GENERATED ALWAYS AS(runtime.owner_bucket(actor_id)) STORED,
    route_scope text NOT NULL CHECK(length(route_scope) BETWEEN 1 AND 1024),
    key_hash bytea NOT NULL CHECK(octet_length(key_hash)=32),
    request_hash bytea NOT NULL CHECK(octet_length(request_hash)=32),
    input jsonb NOT NULL CHECK(jsonb_typeof(input)='object'),
    resource_id uuid NOT NULL,
    binding_hash bytea NOT NULL CHECK(octet_length(binding_hash)=32),
    recovery_epoch uuid NOT NULL,
    correlation_id uuid NOT NULL DEFAULT coalesce(nullif(current_setting('app.correlation_id',true),'')::uuid,gen_random_uuid()),
    state text NOT NULL DEFAULT 'ACCEPTED' CHECK(state IN ('ACCEPTED','SUCCEEDED','FAILED')),
    outcome jsonb,
    receipt_hash bytea CHECK(receipt_hash IS NULL OR octet_length(receipt_hash)=32),
    attempt_id uuid,
    retry_count integer NOT NULL DEFAULT 0 CHECK(retry_count>=0),
    available_at timestamptz NOT NULL DEFAULT now(),
    lease_token uuid,
    lease_until timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    UNIQUE(actor_id,route_scope,key_hash),
    CHECK((lease_token IS NULL)=(lease_until IS NULL)),
    CHECK((state='ACCEPTED' AND outcome IS NULL AND receipt_hash IS NULL AND completed_at IS NULL)
        OR (state IN ('SUCCEEDED','FAILED') AND outcome IS NOT NULL AND receipt_hash IS NOT NULL
            AND completed_at IS NOT NULL AND lease_token IS NULL AND lease_until IS NULL))
);
CREATE INDEX relationship_commands_pending ON app.relationship_commands(owner_bucket,available_at,id) WHERE state='ACCEPTED';
CREATE INDEX relationship_commands_actor_pending ON app.relationship_commands(actor_id,id) WHERE state='ACCEPTED';

CREATE TABLE app.relationship_attempts (
    id uuid PRIMARY KEY,
    command_id uuid NOT NULL REFERENCES app.relationship_commands(id),
    placements jsonb NOT NULL CHECK(jsonb_typeof(placements)='array' AND jsonb_array_length(placements) BETWEEN 1 AND 2),
    decision text NOT NULL DEFAULT 'PREPARING' CHECK(decision IN ('PREPARING','COMMIT','ABORT')),
    error_code text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now(),
    decided_at timestamptz,
    finished_at timestamptz,
    UNIQUE(command_id,id),
    CHECK((decision='PREPARING' AND decided_at IS NULL AND error_code='' AND finished_at IS NULL)
        OR (decision IN ('COMMIT','ABORT') AND decided_at IS NOT NULL)),
    CHECK(decision<>'COMMIT' OR error_code='')
);
ALTER TABLE app.relationship_commands ADD CONSTRAINT relationship_active_attempt
    FOREIGN KEY(id,attempt_id) REFERENCES app.relationship_attempts(command_id,id);

CREATE FUNCTION app.guard_relationship_command() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'immutable relationship command' USING ERRCODE='23514';
    END IF;
    IF (NEW.id,NEW.actor_id,NEW.route_scope,NEW.key_hash,NEW.request_hash,NEW.input,
        NEW.resource_id,NEW.binding_hash,NEW.recovery_epoch,NEW.correlation_id,NEW.created_at)
       IS DISTINCT FROM
       (OLD.id,OLD.actor_id,OLD.route_scope,OLD.key_hash,OLD.request_hash,OLD.input,
        OLD.resource_id,OLD.binding_hash,OLD.recovery_epoch,OLD.correlation_id,OLD.created_at)
       OR (OLD.state IN ('SUCCEEDED','FAILED') AND NEW IS DISTINCT FROM OLD) THEN
        RAISE EXCEPTION 'immutable relationship command' USING ERRCODE='23514';
    END IF;
    IF NEW.attempt_id IS DISTINCT FROM OLD.attempt_id AND OLD.attempt_id IS NOT NULL
       AND NOT EXISTS(SELECT 1 FROM app.relationship_attempts
           WHERE command_id=OLD.id AND id=OLD.attempt_id AND decision='ABORT' AND finished_at IS NOT NULL) THEN
        RAISE EXCEPTION 'previous relationship attempt is unresolved' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER relationship_command_binding BEFORE UPDATE OR DELETE ON app.relationship_commands
    FOR EACH ROW EXECUTE FUNCTION app.guard_relationship_command();

CREATE FUNCTION app.guard_relationship_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'immutable relationship attempt' USING ERRCODE='23514';
    END IF;
    IF (NEW.id,NEW.command_id,NEW.placements,NEW.created_at) IS DISTINCT FROM (OLD.id,OLD.command_id,OLD.placements,OLD.created_at)
       OR (OLD.decision<>'PREPARING' AND (NEW.decision,NEW.error_code,NEW.decided_at) IS DISTINCT FROM (OLD.decision,OLD.error_code,OLD.decided_at))
       OR (OLD.finished_at IS NOT NULL AND NEW.finished_at IS DISTINCT FROM OLD.finished_at) THEN
        RAISE EXCEPTION 'immutable relationship decision' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER relationship_attempt_decision BEFORE UPDATE OR DELETE ON app.relationship_attempts
    FOR EACH ROW EXECUTE FUNCTION app.guard_relationship_attempt();
REVOKE ALL ON FUNCTION app.guard_relationship_command(), app.guard_relationship_attempt() FROM PUBLIC;
