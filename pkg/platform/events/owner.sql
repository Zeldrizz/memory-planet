-- A hash-only historic inbox marker does not reveal the original owner. Keep
-- those markers intact and unresolved until an operator verifies source bytes.
ALTER TABLE runtime.outbox ADD COLUMN owner_id uuid;
UPDATE runtime.outbox
SET owner_id=(convert_from(envelope,'UTF8')::jsonb->>'owner_id')::uuid;
ALTER TABLE runtime.outbox ALTER COLUMN owner_id SET NOT NULL;
ALTER TABLE runtime.outbox ADD CHECK(owner_id<>'00000000-0000-0000-0000-000000000000'::uuid);
ALTER TABLE runtime.outbox ADD COLUMN owner_bucket integer GENERATED ALWAYS AS(
  get_byte(sha256(uuid_send(owner_id)),0)*16 + get_byte(sha256(uuid_send(owner_id)),1)/16
) STORED;
CREATE INDEX outbox_owner_pending ON runtime.outbox(owner_bucket,available_at,created_at,event_id)
  WHERE dispatched_at IS NULL;

ALTER TABLE runtime.inbox ADD COLUMN owner_id uuid;
ALTER TABLE runtime.inbox ADD CHECK(owner_id IS NULL OR owner_id<>'00000000-0000-0000-0000-000000000000'::uuid);
ALTER TABLE runtime.inbox ADD COLUMN owner_bucket integer GENERATED ALWAYS AS(
  get_byte(sha256(uuid_send(owner_id)),0)*16 + get_byte(sha256(uuid_send(owner_id)),1)/16
) STORED;
CREATE INDEX inbox_owner ON runtime.inbox(owner_bucket,producer,event_id);
CREATE INDEX inbox_unresolved ON runtime.inbox(producer,event_id) WHERE owner_id IS NULL;

ALTER TABLE runtime.quarantine ADD COLUMN owner_id uuid;
UPDATE runtime.quarantine
SET owner_id=(convert_from(envelope,'UTF8')::jsonb->>'owner_id')::uuid;
ALTER TABLE runtime.quarantine ALTER COLUMN owner_id SET NOT NULL;
ALTER TABLE runtime.quarantine ADD CHECK(owner_id<>'00000000-0000-0000-0000-000000000000'::uuid);
ALTER TABLE runtime.quarantine ADD COLUMN owner_bucket integer GENERATED ALWAYS AS(
  get_byte(sha256(uuid_send(owner_id)),0)*16 + get_byte(sha256(uuid_send(owner_id)),1)/16
) STORED;
CREATE INDEX quarantine_owner ON runtime.quarantine(owner_bucket,producer,event_id);

ALTER TABLE runtime.rejected_messages ADD COLUMN routing_bucket integer GENERATED ALWAYS AS(
  get_byte(message_sha256,0)*16 + get_byte(message_sha256,1)/16
) STORED;
CREATE INDEX rejected_routing ON runtime.rejected_messages(routing_bucket,message_sha256);

-- Old writers can omit the new column during a coordinated rolling upgrade.
-- Current writers supply the validated owner and avoid reparsing the payload.
CREATE FUNCTION runtime.bind_event_owner()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,runtime
AS $$
DECLARE principal text;
BEGIN
  IF NEW.owner_id IS NULL THEN
    principal:=convert_from(NEW.envelope,'UTF8')::jsonb->>'owner_id';
    IF principal IS NULL OR principal::uuid::text<>principal THEN
      RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='event_owner_invalid';
    END IF;
    NEW.owner_id:=principal::uuid;
  END IF;
  IF TG_OP='UPDATE' THEN
    IF (NEW.producer,NEW.event_id,NEW.envelope,NEW.owner_id)
       IS DISTINCT FROM (OLD.producer,OLD.event_id,OLD.envelope,OLD.owner_id) THEN
      RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='event_binding_immutable';
    END IF;
    IF TG_TABLE_NAME='outbox' THEN
      IF (NEW.recovery_epoch,NEW.subject) IS DISTINCT FROM (OLD.recovery_epoch,OLD.subject) THEN
        RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='event_binding_immutable';
      END IF;
    ELSIF NEW.envelope_sha256 IS DISTINCT FROM OLD.envelope_sha256 THEN
      RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='event_binding_immutable';
    END IF;
  END IF;
  RETURN NEW;
END;
$$;
REVOKE ALL ON FUNCTION runtime.bind_event_owner() FROM PUBLIC;
CREATE TRIGGER outbox_owner_guard BEFORE INSERT OR UPDATE ON runtime.outbox
  FOR EACH ROW EXECUTE FUNCTION runtime.bind_event_owner();
CREATE TRIGGER quarantine_owner_guard BEFORE INSERT OR UPDATE ON runtime.quarantine
  FOR EACH ROW EXECUTE FUNCTION runtime.bind_event_owner();

CREATE FUNCTION runtime.guard_inbox_identity()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,runtime
AS $$
BEGIN
  IF (NEW.producer,NEW.event_id,NEW.envelope_sha256,NEW.applied_at)
      IS DISTINCT FROM (OLD.producer,OLD.event_id,OLD.envelope_sha256,OLD.applied_at)
    OR (OLD.owner_id IS NOT NULL AND NEW.owner_id IS DISTINCT FROM OLD.owner_id) THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='inbox_identity_immutable';
  END IF;
  RETURN NEW;
END;
$$;
REVOKE ALL ON FUNCTION runtime.guard_inbox_identity() FROM PUBLIC;
CREATE TRIGGER inbox_identity_guard BEFORE UPDATE ON runtime.inbox
  FOR EACH ROW EXECUTE FUNCTION runtime.guard_inbox_identity();
