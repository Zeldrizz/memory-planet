-- Operator commands are coordinated by their immutable UUID, not the user.
CREATE TABLE app.operator_role_workflows (
    id uuid PRIMARY KEY CHECK(id <> '00000000-0000-0000-0000-000000000000'),
    owner_bucket integer GENERATED ALWAYS AS(runtime.owner_bucket(id)) STORED,
    target_id uuid NOT NULL CHECK(target_id <> '00000000-0000-0000-0000-000000000000'),
    command jsonb NOT NULL CHECK(jsonb_typeof(command)='object'),
    binding_hash bytea NOT NULL CHECK(octet_length(binding_hash)=32),
    recovery_epoch uuid NOT NULL CHECK(recovery_epoch <> '00000000-0000-0000-0000-000000000000'),
    state text NOT NULL DEFAULT 'ACCEPTED' CHECK(state IN ('ACCEPTED','SUCCEEDED','FAILED')),
    error_code text NOT NULL DEFAULT '' CHECK(error_code IN ('','resource_not_found','version_conflict')),
    result jsonb,
    receipt_hash bytea CHECK(receipt_hash IS NULL OR octet_length(receipt_hash)=32),
    created_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    CHECK((state='ACCEPTED' AND result IS NULL AND receipt_hash IS NULL AND completed_at IS NULL AND error_code='')
       OR (state='SUCCEEDED' AND result IS NOT NULL AND receipt_hash IS NOT NULL AND completed_at IS NOT NULL AND error_code='')
       OR (state='FAILED' AND result IS NOT NULL AND receipt_hash IS NOT NULL AND completed_at IS NOT NULL AND error_code<>''))
);
CREATE INDEX operator_role_workflow_bucket ON app.operator_role_workflows(owner_bucket,id);

CREATE TABLE app.operator_role_receipts (
    id uuid PRIMARY KEY,
    target_id uuid NOT NULL,
    owner_bucket integer GENERATED ALWAYS AS(runtime.owner_bucket(target_id)) STORED,
    binding_hash bytea NOT NULL CHECK(octet_length(binding_hash)=32),
    recovery_epoch uuid NOT NULL CHECK(recovery_epoch <> '00000000-0000-0000-0000-000000000000'),
    error_code text NOT NULL CHECK(error_code IN ('','resource_not_found','version_conflict')),
    result jsonb NOT NULL CHECK(jsonb_typeof(result)='object'),
    created_at timestamptz NOT NULL DEFAULT now(),
    CHECK(id <> '00000000-0000-0000-0000-000000000000'),
    CHECK(target_id <> '00000000-0000-0000-0000-000000000000')
);
CREATE INDEX operator_role_receipt_bucket ON app.operator_role_receipts(owner_bucket,target_id,id);

CREATE FUNCTION app.guard_operator_role_workflow() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'immutable operator role workflow' USING ERRCODE='23514';
    END IF;
    IF (NEW.id,NEW.target_id,NEW.command,NEW.binding_hash,NEW.recovery_epoch,NEW.created_at)
       IS DISTINCT FROM (OLD.id,OLD.target_id,OLD.command,OLD.binding_hash,OLD.recovery_epoch,OLD.created_at)
       OR (OLD.state IN ('SUCCEEDED','FAILED') AND
          (NEW.state,NEW.error_code,NEW.result,NEW.receipt_hash,NEW.completed_at) IS DISTINCT FROM
          (OLD.state,OLD.error_code,OLD.result,OLD.receipt_hash,OLD.completed_at)) THEN
        RAISE EXCEPTION 'immutable operator role workflow' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
REVOKE ALL ON FUNCTION app.guard_operator_role_workflow() FROM PUBLIC;
CREATE TRIGGER operator_role_workflow_immutable BEFORE UPDATE OR DELETE ON app.operator_role_workflows
    FOR EACH ROW EXECUTE FUNCTION app.guard_operator_role_workflow();

CREATE FUNCTION app.guard_operator_role_receipt() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'immutable operator role receipt' USING ERRCODE='23514';
END;
$$;
REVOKE ALL ON FUNCTION app.guard_operator_role_receipt() FROM PUBLIC;
CREATE TRIGGER operator_role_receipt_immutable BEFORE UPDATE OR DELETE ON app.operator_role_receipts
    FOR EACH ROW EXECUTE FUNCTION app.guard_operator_role_receipt();

-- Preserve user referential integrity while admitting technical command scopes.
ALTER TABLE app.jobs DROP CONSTRAINT jobs_owner_id_fkey;
ALTER TABLE app.jobs ADD COLUMN account_owner_id uuid GENERATED ALWAYS AS(
    CASE WHEN kind<>'OPERATOR_ROLE' THEN owner_id END
) STORED REFERENCES app.users(id);
ALTER TABLE app.jobs ADD COLUMN operator_command_id uuid GENERATED ALWAYS AS(
    CASE WHEN kind='OPERATOR_ROLE' THEN owner_id END
) STORED REFERENCES app.operator_role_workflows(id);
ALTER TABLE app.jobs ADD CONSTRAINT operator_role_job_binding CHECK(
    kind<>'OPERATOR_ROLE' OR (owner_id=aggregate_id AND aggregate_type='operator_command' AND aggregate_generation=1)
);

ALTER TABLE app.jobs DROP CONSTRAINT background_job_owner_required;
ALTER TABLE app.jobs ADD CONSTRAINT background_job_owner_required
    CHECK(kind NOT IN ('MAIL','PRIVACY_JOURNAL','ADMIN_QUOTA','ADMIN_ACCOUNT','OPERATOR_ROLE') OR owner_id IS NOT NULL);
