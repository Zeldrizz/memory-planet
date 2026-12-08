-- Login keys and account UUIDs have independent bucket placements. All keys
-- remain reserved until an immutable commit/abort decision is applied.
CREATE FUNCTION runtime.principal_bucket(principal_kind text,principal_login text)
RETURNS integer LANGUAGE sql IMMUTABLE STRICT
SET search_path=pg_catalog
AS $$
  SELECT (get_byte(sha256(convert_to(principal_kind,'UTF8') || decode('00','hex') || convert_to(principal_login,'UTF8')),0)<<4)
    | (get_byte(sha256(convert_to(principal_kind,'UTF8') || decode('00','hex') || convert_to(principal_login,'UTF8')),1)>>4);
$$;
REVOKE ALL ON FUNCTION runtime.principal_bucket(text,text) FROM PUBLIC;

CREATE TABLE app.login_directory (
  kind text NOT NULL CHECK(kind IN ('email','handle')),
  login text NOT NULL CHECK(login=lower(login) AND char_length(login) BETWEEN 1 AND 254),
  owner_id uuid NOT NULL,
  command_id uuid NOT NULL,
  state text NOT NULL CHECK(state IN ('RESERVED','ACTIVE')),
  bucket integer GENERATED ALWAYS AS(runtime.principal_bucket(kind,login)) STORED,
  PRIMARY KEY(kind,login),
  UNIQUE(kind,command_id)
);

CREATE TABLE app.registration_workflows (
  id uuid PRIMARY KEY,
  owner_id uuid NOT NULL,
  recovery_epoch uuid NOT NULL,
  payload_hash text NOT NULL CHECK(payload_hash ~ '^[a-f0-9]{64}$'),
  coordinator_bucket integer NOT NULL CHECK(coordinator_bucket BETWEEN 0 AND 4095),
  owner_bucket integer NOT NULL CHECK(owner_bucket BETWEEN 0 AND 4095),
  handle_bucket integer NOT NULL CHECK(handle_bucket BETWEEN 0 AND 4095),
  email text,
  handle text,
  sealed_payload bytea,
  payload_key_id text,
  decision text NOT NULL DEFAULT 'PENDING' CHECK(decision IN ('PENDING','COMMIT','ABORT')),
  completed boolean NOT NULL DEFAULT false,
  available_at timestamptz NOT NULL DEFAULT now(),
  lease_id uuid,
  lease_until timestamptz,
  attempts integer NOT NULL DEFAULT 0 CHECK(attempts>=0),
  created_at timestamptz NOT NULL DEFAULT now(),
  completed_at timestamptz,
  CHECK((lease_id IS NULL)=(lease_until IS NULL)),
  CHECK(NOT completed OR (decision<>'PENDING' AND lease_id IS NULL AND completed_at IS NOT NULL)),
  CHECK(completed OR (email IS NOT NULL AND handle IS NOT NULL AND sealed_payload IS NOT NULL AND payload_key_id IS NOT NULL)),
  CHECK(email IS NULL OR coordinator_bucket=runtime.principal_bucket('email',email)),
  CHECK(handle IS NULL OR handle_bucket=runtime.principal_bucket('handle',handle)),
  CHECK(owner_bucket=runtime.owner_bucket(owner_id))
);
CREATE INDEX registration_ready ON app.registration_workflows(coordinator_bucket,available_at,id) WHERE NOT completed;

CREATE TABLE app.registration_participants (
  command_id uuid NOT NULL,
  role text NOT NULL CHECK(role IN ('OWNER','HANDLE')),
  owner_id uuid NOT NULL,
  recovery_epoch uuid NOT NULL,
  payload_hash text NOT NULL CHECK(payload_hash ~ '^[a-f0-9]{64}$'),
  coordinator_bucket integer NOT NULL CHECK(coordinator_bucket BETWEEN 0 AND 4095),
  bucket integer NOT NULL CHECK(bucket BETWEEN 0 AND 4095),
  decision text NOT NULL DEFAULT 'PENDING' CHECK(decision IN ('PENDING','COMMIT','ABORT','RELEASED')),
  PRIMARY KEY(command_id,role)
);
CREATE INDEX registration_participants_bucket ON app.registration_participants(bucket,command_id,role);

CREATE TABLE app.account_registration_receipts (
  owner_id uuid PRIMARY KEY REFERENCES app.users(id),
  command_id uuid NOT NULL UNIQUE,
  payload_hash text NOT NULL CHECK(payload_hash ~ '^[a-f0-9]{64}$'),
  coordinator_bucket integer NOT NULL CHECK(coordinator_bucket BETWEEN 0 AND 4095)
);

CREATE FUNCTION app.registration_workflow_guard()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,app
AS $$
BEGIN
  IF (NEW.id,NEW.owner_id,NEW.recovery_epoch,NEW.payload_hash,NEW.coordinator_bucket,NEW.owner_bucket,NEW.handle_bucket,NEW.created_at)
    IS DISTINCT FROM (OLD.id,OLD.owner_id,OLD.recovery_epoch,OLD.payload_hash,OLD.coordinator_bucket,OLD.owner_bucket,OLD.handle_bucket,OLD.created_at)
    OR (OLD.decision<>'PENDING' AND NEW.decision<>OLD.decision)
    OR (OLD.completed AND NOT NEW.completed)
    OR (NOT NEW.completed AND (NEW.email,NEW.handle,NEW.sealed_payload,NEW.payload_key_id) IS DISTINCT FROM (OLD.email,OLD.handle,OLD.sealed_payload,OLD.payload_key_id))
  THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='registration_binding_immutable'; END IF;
  RETURN NEW;
END;
$$;
REVOKE ALL ON FUNCTION app.registration_workflow_guard() FROM PUBLIC;
CREATE TRIGGER registration_workflow_guard BEFORE UPDATE ON app.registration_workflows
  FOR EACH ROW EXECUTE FUNCTION app.registration_workflow_guard();

CREATE FUNCTION app.registration_participant_guard()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,app
AS $$
BEGIN
  IF (NEW.command_id,NEW.role,NEW.owner_id,NEW.recovery_epoch,NEW.payload_hash,NEW.coordinator_bucket,NEW.bucket)
    IS DISTINCT FROM (OLD.command_id,OLD.role,OLD.owner_id,OLD.recovery_epoch,OLD.payload_hash,OLD.coordinator_bucket,OLD.bucket)
    OR (OLD.decision='ABORT' AND NEW.decision<>'ABORT')
    OR (OLD.decision='RELEASED' AND NEW.decision<>'RELEASED')
    OR (OLD.decision='COMMIT' AND NEW.decision NOT IN ('COMMIT','RELEASED'))
  THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='registration_participant_immutable'; END IF;
  RETURN NEW;
END;
$$;
REVOKE ALL ON FUNCTION app.registration_participant_guard() FROM PUBLIC;
CREATE TRIGGER registration_participant_guard BEFORE UPDATE ON app.registration_participants
  FOR EACH ROW EXECUTE FUNCTION app.registration_participant_guard();
