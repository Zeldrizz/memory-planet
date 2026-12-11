-- The admission author locates the Identity ledger, not the Media storage
-- account. Old receipts without verified provenance deliberately stay nullable.
ALTER TABLE app.quota_commands
    ADD COLUMN actor_id uuid CHECK (actor_id <> '00000000-0000-0000-0000-000000000000');

-- A retained producer envelope supplies the historical author. Require every
-- relational/envelope binding and one unambiguous owner for this exact command.
WITH envelopes AS MATERIALIZED (
    SELECT event_id, recovery_epoch, subject,
           convert_from(envelope, 'UTF8')::jsonb AS payload
    FROM runtime.outbox
    WHERE producer = 'media'
      AND subject LIKE 'mp.%.media.quota_command.completed.v1'
), authors AS (
    SELECT q.id, min(e.payload->>'owner_id')::uuid AS actor_id
    FROM app.quota_commands AS q
    JOIN envelopes AS e
      ON e.recovery_epoch = q.recovery_epoch
     AND e.payload->>'aggregate_id' = q.id::text
    WHERE e.payload->>'event_id' = e.event_id::text
      AND e.payload->>'recovery_epoch' = e.recovery_epoch::text
      AND e.subject = 'mp.' || e.recovery_epoch::text || '.media.quota_command.completed.v1'
      AND e.payload->>'producer' = 'media'
      AND e.payload->>'type' = 'media.quota_command.completed.v1'
      AND e.payload->>'aggregate_type' = 'quota_command'
      AND e.payload->>'schema_version' = '1'
      AND e.payload->>'owner_id' ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
      AND e.payload->>'owner_id' <> '00000000-0000-0000-0000-000000000000'
    GROUP BY q.id
    HAVING count(DISTINCT e.payload->>'owner_id') = 1
)
UPDATE app.quota_commands AS q
SET actor_id = a.actor_id
FROM authors AS a
WHERE q.id = a.id;

CREATE FUNCTION app.guard_quota_command() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.actor_id IS NULL THEN
            RAISE EXCEPTION 'quota command author required' USING ERRCODE = '23514';
        END IF;
    ELSIF NEW.id IS DISTINCT FROM OLD.id
       OR NEW.binding_hash IS DISTINCT FROM OLD.binding_hash
       OR NEW.receipt IS DISTINCT FROM OLD.receipt
       OR (OLD.actor_id IS NOT NULL AND NEW.actor_id IS DISTINCT FROM OLD.actor_id) THEN
        RAISE EXCEPTION 'immutable quota command binding' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
REVOKE ALL ON FUNCTION app.guard_quota_command() FROM PUBLIC;
CREATE TRIGGER quota_command_binding
    BEFORE INSERT OR UPDATE ON app.quota_commands
    FOR EACH ROW EXECUTE FUNCTION app.guard_quota_command();
