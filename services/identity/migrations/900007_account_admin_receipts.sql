-- An administrative actor and its target can live on different primaries.
-- The target remains a canonical identifier, not a local-user foreign key.
ALTER TABLE app.admin_commands DROP CONSTRAINT admin_commands_target_id_fkey;
ALTER TABLE app.account_admin_audit DROP CONSTRAINT account_admin_audit_target_id_fkey;

CREATE TABLE app.admin_target_receipts (
    id uuid PRIMARY KEY,
    actor_id uuid NOT NULL CHECK(actor_id <> '00000000-0000-0000-0000-000000000000'),
    target_id uuid NOT NULL,
    owner_bucket integer GENERATED ALWAYS AS(runtime.owner_bucket(target_id)) STORED,
    binding_hash bytea NOT NULL CHECK(octet_length(binding_hash) = 32),
    recovery_epoch uuid NOT NULL CHECK(recovery_epoch <> '00000000-0000-0000-0000-000000000000'),
    error_code text NOT NULL DEFAULT '' CHECK(error_code IN (
        '', 'resource_not_found', 'operation_not_allowed', 'state_conflict', 'version_conflict'
    )),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK(id <> '00000000-0000-0000-0000-000000000000'),
    CHECK(target_id <> '00000000-0000-0000-0000-000000000000')
);
-- Missing/deleted targets also need a durable negative receipt; no FK can
-- represent those failures. Successful effects and receipts share one commit.
CREATE INDEX admin_target_receipts_owner ON app.admin_target_receipts(owner_bucket,target_id,id);

ALTER TABLE app.admin_commands ADD CONSTRAINT admin_command_outcome_shape CHECK (
    (state = 'ACCEPTED' AND result IS NULL AND receipt_hash IS NULL AND completed_at IS NULL)
    OR (state IN ('SUCCEEDED', 'FAILED') AND result IS NOT NULL
        AND jsonb_typeof(result) = 'object' AND completed_at IS NOT NULL)
);
ALTER TABLE app.admin_commands ADD CONSTRAINT admin_command_receipt_hash_size
    CHECK(receipt_hash IS NULL OR octet_length(receipt_hash) = 32);

CREATE FUNCTION app.guard_admin_command_binding() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.id, NEW.actor_id, NEW.session_id, NEW.route_scope, NEW.key_hash,
        NEW.request_hash, NEW.binding_hash, NEW.action, NEW.target_id,
        NEW.expected_version, NEW.parameters, NEW.created_at)
       IS DISTINCT FROM
       (OLD.id, OLD.actor_id, OLD.session_id, OLD.route_scope, OLD.key_hash,
        OLD.request_hash, OLD.binding_hash, OLD.action, OLD.target_id,
        OLD.expected_version, OLD.parameters, OLD.created_at) THEN
        RAISE EXCEPTION 'immutable administrative command' USING ERRCODE = '23514';
    END IF;
    IF OLD.state IN ('SUCCEEDED', 'FAILED') AND
       (NEW.state, NEW.result, NEW.receipt_hash, NEW.completed_at) IS DISTINCT FROM
       (OLD.state, OLD.result, OLD.receipt_hash, OLD.completed_at) THEN
        RAISE EXCEPTION 'terminal administrative command' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
REVOKE ALL ON FUNCTION app.guard_admin_command_binding() FROM PUBLIC;
CREATE TRIGGER admin_command_binding BEFORE UPDATE ON app.admin_commands
    FOR EACH ROW EXECUTE FUNCTION app.guard_admin_command_binding();

CREATE FUNCTION app.guard_admin_target_receipt() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'immutable administrative target receipt' USING ERRCODE = '23514';
END;
$$;
REVOKE ALL ON FUNCTION app.guard_admin_target_receipt() FROM PUBLIC;
CREATE TRIGGER admin_target_receipt_binding BEFORE UPDATE OR DELETE ON app.admin_target_receipts
    FOR EACH ROW EXECUTE FUNCTION app.guard_admin_target_receipt();

ALTER TABLE app.jobs DROP CONSTRAINT background_job_owner_required;
ALTER TABLE app.jobs ADD CONSTRAINT background_job_owner_required
    CHECK(kind NOT IN ('MAIL','PRIVACY_JOURNAL','ADMIN_QUOTA','ADMIN_ACCOUNT') OR owner_id IS NOT NULL);
