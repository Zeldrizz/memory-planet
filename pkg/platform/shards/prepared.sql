-- A participant receipt commits with its domain effect. It is never removed by
-- short-lived HTTP idempotency cleanup or rewritten by a recovered coordinator.
CREATE TABLE runtime.prepared_receipts (
  command_id uuid NOT NULL,
  recovery_epoch uuid NOT NULL,
  shard_id text NOT NULL,
  binding_hash bytea NOT NULL CHECK (octet_length(binding_hash) = 32),
  recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (recovery_epoch, command_id)
);

CREATE FUNCTION runtime.guard_prepared_receipt()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
BEGIN
  RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'prepared_receipt_is_immutable';
END;
$$;

CREATE TRIGGER prepared_receipt_immutable
BEFORE UPDATE OR DELETE ON runtime.prepared_receipts
FOR EACH ROW EXECUTE FUNCTION runtime.guard_prepared_receipt();

-- Resolution must still work when a freeze is waiting for prepared locks.
-- This function authorizes no domain query or new preparation. The GID binds
-- service, physical shard, recovery epoch, command and complete owner scope.
CREATE FUNCTION runtime.require_prepared_identity(
  requested_service text,
  requested_shard text,
  requested_epoch uuid
)
RETURNS void
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, runtime, app
AS $$
BEGIN
  IF pg_is_in_recovery() OR NOT EXISTS (
    SELECT 1
    FROM runtime.shard_identity AS shard
    CROSS JOIN app.runtime_control AS control
    WHERE shard.singleton AND control.singleton
      AND shard.service = requested_service
      AND shard.shard_id = requested_shard
      AND shard.recovery_epoch = requested_epoch
      AND control.recovery_epoch = requested_epoch
  ) THEN
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'prepared_identity_unavailable';
  END IF;
END;
$$;

REVOKE ALL ON runtime.prepared_receipts FROM PUBLIC;
REVOKE ALL ON FUNCTION runtime.guard_prepared_receipt() FROM PUBLIC;
REVOKE ALL ON FUNCTION runtime.require_prepared_identity(text, text, uuid) FROM PUBLIC;

-- A terminal ABORT fence excludes even a stale coordinator that reaches this
-- primary after recovery has already examined pg_prepared_xacts. A preparer
-- locks the gate through PREPARE; a resolver changes it only after that lock ends.
CREATE TABLE runtime.prepared_gates (
  command_id uuid NOT NULL,
  recovery_epoch uuid NOT NULL,
  shard_id text NOT NULL,
  binding_hash bytea NOT NULL CHECK (octet_length(binding_hash) = 32),
  state text NOT NULL CHECK (state IN ('OPEN', 'ABORTED')),
  recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (recovery_epoch, command_id)
);

CREATE FUNCTION runtime.guard_prepared_gate()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
BEGIN
  IF TG_OP = 'DELETE' THEN
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'prepared_gate_is_immutable';
  END IF;
  IF ROW(NEW.command_id, NEW.recovery_epoch, NEW.shard_id, NEW.binding_hash, NEW.recorded_at)
       IS DISTINCT FROM
     ROW(OLD.command_id, OLD.recovery_epoch, OLD.shard_id, OLD.binding_hash, OLD.recorded_at)
     OR NOT (OLD.state = 'OPEN' AND NEW.state = 'ABORTED') THEN
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'prepared_gate_transition_invalid';
  END IF;
  RETURN NEW;
END;
$$;

CREATE TRIGGER prepared_gate_immutable
BEFORE UPDATE OR DELETE ON runtime.prepared_gates
FOR EACH ROW EXECUTE FUNCTION runtime.guard_prepared_gate();

REVOKE ALL ON runtime.prepared_gates FROM PUBLIC;
REVOKE ALL ON FUNCTION runtime.guard_prepared_gate() FROM PUBLIC;
