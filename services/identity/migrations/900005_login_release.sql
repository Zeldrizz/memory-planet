-- Deletion keeps enough encrypted state to finish index cleanup after a crash.
-- Completed commands retain only binding and acknowledgement evidence.
CREATE TABLE app.login_releases (
  workflow_id uuid PRIMARY KEY REFERENCES app.account_deletions(id),
  owner_id uuid NOT NULL UNIQUE REFERENCES app.users(id),
  generation bigint NOT NULL CHECK(generation>0),
  recovery_epoch uuid NOT NULL,
  registration_id uuid NOT NULL,
  registration_hash text NOT NULL CHECK(registration_hash ~ '^[a-f0-9]{64}$'),
  coordinator_bucket integer NOT NULL CHECK(coordinator_bucket BETWEEN 0 AND 4095),
  handle_bucket integer NOT NULL CHECK(handle_bucket BETWEEN 0 AND 4095),
  owner_bucket integer GENERATED ALWAYS AS(runtime.owner_bucket(owner_id)) STORED,
  release_hash text NOT NULL CHECK(release_hash ~ '^[a-f0-9]{64}$'),
  sealed_payload bytea,
  payload_key_id text,
  email_done boolean NOT NULL DEFAULT false,
  handle_done boolean NOT NULL DEFAULT false,
  completed_at timestamptz,
  CHECK((completed_at IS NOT NULL)=(email_done AND handle_done)),
  CHECK((completed_at IS NULL AND sealed_payload IS NOT NULL AND payload_key_id IS NOT NULL)
    OR (completed_at IS NOT NULL AND sealed_payload IS NULL AND payload_key_id IS NULL))
);

CREATE FUNCTION app.login_release_guard()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,app
AS $$
BEGIN
  IF (NEW.workflow_id,NEW.owner_id,NEW.generation,NEW.recovery_epoch,NEW.registration_id,
      NEW.registration_hash,NEW.coordinator_bucket,NEW.handle_bucket,NEW.release_hash)
    IS DISTINCT FROM
     (OLD.workflow_id,OLD.owner_id,OLD.generation,OLD.recovery_epoch,OLD.registration_id,
      OLD.registration_hash,OLD.coordinator_bucket,OLD.handle_bucket,OLD.release_hash)
    OR (OLD.email_done AND NOT NEW.email_done) OR (OLD.handle_done AND NOT NEW.handle_done)
    OR (OLD.completed_at IS NOT NULL AND
      (NEW.email_done,NEW.handle_done,NEW.completed_at,NEW.sealed_payload,NEW.payload_key_id)
      IS DISTINCT FROM (OLD.email_done,OLD.handle_done,OLD.completed_at,OLD.sealed_payload,OLD.payload_key_id))
    OR (NEW.completed_at IS NULL AND (NEW.sealed_payload,NEW.payload_key_id)
        IS DISTINCT FROM (OLD.sealed_payload,OLD.payload_key_id))
  THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='login_release_immutable'; END IF;
  RETURN NEW;
END;
$$;
REVOKE ALL ON FUNCTION app.login_release_guard() FROM PUBLIC;
CREATE TRIGGER login_release_guard BEFORE UPDATE ON app.login_releases
  FOR EACH ROW EXECUTE FUNCTION app.login_release_guard();

-- Prevent an older finalizer from completing deletion without clearing indices.
CREATE FUNCTION app.login_release_user_guard()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,app
AS $$
BEGIN
  IF NEW.state='DELETED' AND OLD.state<>'DELETED'
    AND EXISTS(SELECT 1 FROM app.account_registration_receipts WHERE owner_id=NEW.id)
    AND NOT EXISTS(SELECT 1 FROM app.login_releases
      WHERE owner_id=NEW.id AND generation=NEW.generation AND completed_at IS NOT NULL)
  THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='login_release_incomplete'; END IF;
  RETURN NEW;
END;
$$;
REVOKE ALL ON FUNCTION app.login_release_user_guard() FROM PUBLIC;
CREATE TRIGGER login_release_user_guard BEFORE UPDATE OF state ON app.users
  FOR EACH ROW EXECUTE FUNCTION app.login_release_user_guard();

ALTER TABLE app.account_deletions ADD COLUMN owner_bucket integer
  GENERATED ALWAYS AS(runtime.owner_bucket(owner_id)) STORED;
CREATE INDEX account_deletions_bucket_ready ON app.account_deletions(owner_bucket,available_at,id)
  WHERE state='PENDING';
