-- The caller's owner shard binds a public idempotency key before any effect.
-- Target receipts remain immutable even after the response ledger has advanced.
CREATE TABLE app.owner_commands (
    id uuid PRIMARY KEY CHECK(id<>'00000000-0000-0000-0000-000000000000'),
    actor_id uuid NOT NULL REFERENCES app.subjects(id),
    owner_bucket integer GENERATED ALWAYS AS(runtime.owner_bucket(actor_id)) STORED,
    target_id uuid NOT NULL CHECK(target_id<>'00000000-0000-0000-0000-000000000000'),
    route_scope text NOT NULL CHECK(length(route_scope) BETWEEN 1 AND 1024),
    key_hash bytea NOT NULL CHECK(octet_length(key_hash)=32),
    request_hash bytea NOT NULL CHECK(octet_length(request_hash)=32),
    payload_hash bytea NOT NULL CHECK(octet_length(payload_hash)=32),
    binding_hash bytea NOT NULL CHECK(octet_length(binding_hash)=32),
    recovery_epoch uuid NOT NULL,
    payload_encrypted bytea,
    payload_key_id text,
    state text NOT NULL DEFAULT 'ACCEPTED' CHECK(state IN ('ACCEPTED','SUCCEEDED','FAILED')),
    outcome jsonb,
    receipt_hash bytea CHECK(receipt_hash IS NULL OR octet_length(receipt_hash)=32),
    lease_token uuid,
    lease_until timestamptz,
    available_at timestamptz NOT NULL DEFAULT now(),
    correlation_id uuid NOT NULL DEFAULT coalesce(nullif(current_setting('app.correlation_id',true),'')::uuid,gen_random_uuid()),
    created_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    UNIQUE(actor_id,route_scope,key_hash),
    CHECK((lease_token IS NULL)=(lease_until IS NULL)),
    CHECK((state='ACCEPTED' AND payload_encrypted IS NOT NULL AND payload_key_id IS NOT NULL
            AND outcome IS NULL AND receipt_hash IS NULL AND completed_at IS NULL)
        OR (state IN ('SUCCEEDED','FAILED') AND payload_encrypted IS NULL AND payload_key_id IS NULL
            AND outcome IS NOT NULL AND receipt_hash IS NOT NULL AND completed_at IS NOT NULL
            AND lease_token IS NULL AND lease_until IS NULL))
);
CREATE INDEX owner_commands_pending ON app.owner_commands(owner_bucket,available_at,id)
    WHERE state='ACCEPTED';

CREATE TABLE app.owner_command_receipts (
    id uuid PRIMARY KEY CHECK(id<>'00000000-0000-0000-0000-000000000000'),
    actor_id uuid NOT NULL,
    target_id uuid NOT NULL REFERENCES app.subjects(id),
    owner_bucket integer GENERATED ALWAYS AS(runtime.owner_bucket(target_id)) STORED,
    binding_hash bytea NOT NULL CHECK(octet_length(binding_hash)=32),
    recovery_epoch uuid NOT NULL,
    outcome jsonb NOT NULL CHECK(jsonb_typeof(outcome)='object'),
    receipt_hash bytea NOT NULL CHECK(octet_length(receipt_hash)=32),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX owner_command_receipts_owner ON app.owner_command_receipts(owner_bucket,target_id,id);

CREATE FUNCTION app.guard_owner_command() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'immutable owner command binding' USING ERRCODE='23514';
    END IF;
    IF (NEW.id,NEW.actor_id,NEW.target_id,NEW.route_scope,NEW.key_hash,NEW.request_hash,
        NEW.payload_hash,NEW.binding_hash,NEW.recovery_epoch,NEW.created_at,NEW.correlation_id)
       IS DISTINCT FROM
       (OLD.id,OLD.actor_id,OLD.target_id,OLD.route_scope,OLD.key_hash,OLD.request_hash,
        OLD.payload_hash,OLD.binding_hash,OLD.recovery_epoch,OLD.created_at,OLD.correlation_id)
       OR (OLD.state='ACCEPTED' AND NEW.state='ACCEPTED' AND
           (NEW.payload_encrypted,NEW.payload_key_id) IS DISTINCT FROM (OLD.payload_encrypted,OLD.payload_key_id))
       OR (OLD.state IN ('SUCCEEDED','FAILED') AND
           (NEW.state,NEW.outcome,NEW.receipt_hash,NEW.completed_at) IS DISTINCT FROM
           (OLD.state,OLD.outcome,OLD.receipt_hash,OLD.completed_at)) THEN
        RAISE EXCEPTION 'immutable owner command binding' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
REVOKE ALL ON FUNCTION app.guard_owner_command() FROM PUBLIC;
CREATE TRIGGER owner_command_binding BEFORE UPDATE OR DELETE ON app.owner_commands
    FOR EACH ROW EXECUTE FUNCTION app.guard_owner_command();

CREATE FUNCTION app.guard_owner_command_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'immutable owner command receipt' USING ERRCODE='23514';
END;
$$;
REVOKE ALL ON FUNCTION app.guard_owner_command_receipt() FROM PUBLIC;
CREATE TRIGGER owner_command_receipt_immutable BEFORE UPDATE OR DELETE ON app.owner_command_receipts
    FOR EACH ROW EXECUTE FUNCTION app.guard_owner_command_receipt();
