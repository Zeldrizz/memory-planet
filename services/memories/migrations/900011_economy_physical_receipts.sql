-- The physical outcome must not be overwritten by a later logical fence.
-- Historical terminal rows have no reliable physical outcome: fetch the exact
-- retained Media receipt rather than guessing it from the logical error code.
ALTER TABLE app.economy_commands
    ADD COLUMN physical_receipt jsonb,
    ADD COLUMN receipt_source text NOT NULL DEFAULT 'LEGACY';

UPDATE app.economy_commands SET receipt_source='PENDING' WHERE state='PENDING';
ALTER TABLE app.economy_commands ALTER COLUMN receipt_source SET DEFAULT 'PENDING';
ALTER TABLE app.economy_commands ADD CONSTRAINT economy_receipt_origin CHECK (
    (state='PENDING' AND receipt_source='PENDING' AND physical_receipt IS NULL)
    OR (state<>'PENDING' AND receipt IS NOT NULL AND completed_at IS NOT NULL AND (
        (receipt_source='PHYSICAL' AND physical_receipt IS NOT NULL)
        OR (receipt_source IN ('LEGACY','RECOVERY_UNDELIVERED') AND physical_receipt IS NULL)
    ))
);
ALTER TABLE app.economy_commands ADD CONSTRAINT economy_physical_binding CHECK (
    physical_receipt IS NULL OR (
        jsonb_typeof(physical_receipt)='object'
        AND physical_receipt ?& ARRAY['id','admission_hash']
        AND physical_receipt - ARRAY['id','admission_hash','error_code'] = '{}'::jsonb
        AND jsonb_typeof(physical_receipt->'id')='string'
        AND jsonb_typeof(physical_receipt->'admission_hash')='string'
        AND physical_receipt->>'id'=id::text
        AND physical_receipt->>'admission_hash'=admission_hash
        AND (NOT physical_receipt ? 'error_code' OR (
            jsonb_typeof(physical_receipt->'error_code')='string'
            AND physical_receipt->>'error_code' IN ('','state_conflict','resource_not_found')
        ))
    )
);

CREATE FUNCTION app.guard_economy_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.state<>'PENDING' THEN
        IF (NEW.state,NEW.receipt,NEW.completed_at) IS DISTINCT FROM
            (OLD.state,OLD.receipt,OLD.completed_at)
            OR (OLD.receipt_source<>'LEGACY' AND
                (NEW.receipt_source,NEW.physical_receipt) IS DISTINCT FROM
                (OLD.receipt_source,OLD.physical_receipt))
            OR (OLD.receipt_source='LEGACY' AND NEW.receipt_source NOT IN ('LEGACY','PHYSICAL')) THEN
            RAISE EXCEPTION 'immutable economy receipt' USING ERRCODE='23514';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER economy_receipt_immutable BEFORE UPDATE ON app.economy_commands
    FOR EACH ROW EXECUTE FUNCTION app.guard_economy_receipt();
REVOKE ALL ON FUNCTION app.guard_economy_receipt() FROM PUBLIC;

-- A recovery job only reads Media's retained receipt. It never submits an old
-- terminal command for physical execution. Missing receipts remain unresolved.
UPDATE app.job_attempts SET finished_at=now(),outcome='CANCELLED',error_code='processing_interrupted'
WHERE finished_at IS NULL AND job_id IN (
    SELECT j.id FROM app.jobs j JOIN app.economy_commands e ON e.id=j.aggregate_id
    WHERE j.kind='ECONOMY_COMMAND' AND e.receipt_source='LEGACY'
);
INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key,max_attempts)
SELECT owner_id,'ECONOMY_COMMAND','economy_command',id,'economy-command:'||id::text,2147483647
FROM app.economy_commands WHERE receipt_source='LEGACY'
ON CONFLICT(dedupe_key) DO UPDATE SET
    state='PENDING',available_at=now(),lease_token=NULL,lease_until=NULL,heartbeat_at=NULL,
    last_error_code=NULL,max_attempts=2147483647,updated_at=now();
