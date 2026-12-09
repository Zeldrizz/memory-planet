-- An accepted physical command keeps its owner, resource and immutable input
-- across retries. Scheduling, state and journal acknowledgement may progress.
CREATE FUNCTION app.guard_economy_request_binding() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.id,NEW.owner_id,NEW.asset_id,NEW.admission,NEW.admission_hash,NEW.variant_id,
        NEW.original_blob_id,NEW.manifest_id,NEW.generation,NEW.memory_generation,
        NEW.owner_generation,NEW.recovery_epoch,NEW.created_at) IS DISTINCT FROM
       (OLD.id,OLD.owner_id,OLD.asset_id,OLD.admission,OLD.admission_hash,OLD.variant_id,
        OLD.original_blob_id,OLD.manifest_id,OLD.generation,OLD.memory_generation,
        OLD.owner_generation,OLD.recovery_epoch,OLD.created_at) THEN
        RAISE EXCEPTION 'immutable Media economy request' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER economy_request_binding BEFORE UPDATE ON app.economy_requests
    FOR EACH ROW EXECUTE FUNCTION app.guard_economy_request_binding();
REVOKE ALL ON FUNCTION app.guard_economy_request_binding() FROM PUBLIC;

CREATE FUNCTION app.guard_economy_command_binding() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW IS DISTINCT FROM OLD THEN
        RAISE EXCEPTION 'immutable Media economy command' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER economy_command_binding BEFORE UPDATE ON app.economy_commands
    FOR EACH ROW EXECUTE FUNCTION app.guard_economy_command_binding();
REVOKE ALL ON FUNCTION app.guard_economy_command_binding() FROM PUBLIC;
