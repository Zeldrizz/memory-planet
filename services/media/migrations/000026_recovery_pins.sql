-- Operator-only immutable set inventory. Kept outside the runtime write gate:
-- a snapshot is pinned while all ordinary writers are frozen.
CREATE TABLE runtime.recovery_pin_sets (
    recovery_set_id uuid PRIMARY KEY,
    epoch bigint NOT NULL CHECK(epoch>0),
    state text NOT NULL CHECK(state IN ('ACTIVE','RELEASED')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    released_at timestamptz
);
CREATE TABLE runtime.recovery_pin_objects (
    recovery_set_id uuid NOT NULL REFERENCES runtime.recovery_pin_sets(recovery_set_id),
    blob_id uuid NOT NULL REFERENCES app.blob_objects(id),
    object_key text NOT NULL,
    bytes bigint NOT NULL CHECK(bytes>=0),
    sha256 text NOT NULL CHECK(sha256 ~ '^[a-f0-9]{64}$'),
    PRIMARY KEY(recovery_set_id,blob_id)
);
CREATE INDEX recovery_pin_objects_blob ON runtime.recovery_pin_objects(blob_id);
REVOKE ALL ON runtime.recovery_pin_sets,runtime.recovery_pin_objects FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON runtime.recovery_pin_sets,runtime.recovery_pin_objects
    FROM mp_media_runtime;

CREATE FUNCTION runtime.acquire_recovery_pins(wanted_id uuid,wanted_epoch bigint) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog AS $body$
DECLARE old_state text; old_epoch bigint; current_id uuid; current_epoch bigint; current_phase text;
BEGIN
    IF wanted_id IS NULL OR wanted_epoch IS NULL OR wanted_epoch<=0 THEN
        RAISE EXCEPTION 'invalid recovery fence' USING ERRCODE='55000';
    END IF;
    SELECT recovery_set_id,epoch,phase INTO STRICT current_id,current_epoch,current_phase
        FROM runtime.recovery_barrier WHERE singleton FOR SHARE;
    SELECT state,epoch INTO old_state,old_epoch FROM runtime.recovery_pin_sets
        WHERE recovery_set_id=wanted_id FOR UPDATE;
    IF FOUND THEN
        IF old_state='ACTIVE' AND old_epoch=wanted_epoch THEN RETURN; END IF;
        RAISE EXCEPTION 'closed or mismatched pin workflow' USING ERRCODE='55000';
    END IF;
    IF current_phase<>'FROZEN' OR current_id IS DISTINCT FROM wanted_id OR current_epoch<>wanted_epoch THEN
        RAISE EXCEPTION 'recovery fence mismatch' USING ERRCODE='55000';
    END IF;
    IF EXISTS(SELECT 1 FROM app.blob_objects WHERE state='AVAILABLE'
        AND (actual_bytes IS NULL OR sha256 IS NULL OR sha256 !~ '^[a-f0-9]{64}$' OR health<>'HEALTHY')) THEN
        RAISE EXCEPTION 'unverified live blob prevents backup' USING ERRCODE='55000';
    END IF;
    INSERT INTO runtime.recovery_pin_sets VALUES(wanted_id,wanted_epoch,'ACTIVE',clock_timestamp(),NULL);
    INSERT INTO runtime.recovery_pin_objects(recovery_set_id,blob_id,object_key,bytes,sha256)
        SELECT wanted_id,id,object_key,actual_bytes,sha256 FROM app.blob_objects
        WHERE state IN ('AVAILABLE','RETIRED') AND actual_bytes IS NOT NULL
          AND sha256 ~ '^[a-f0-9]{64}$' AND health='HEALTHY';
END
$body$;
REVOKE ALL ON FUNCTION runtime.acquire_recovery_pins(uuid,bigint) FROM PUBLIC;

CREATE FUNCTION runtime.release_recovery_pins(wanted_id uuid,wanted_epoch bigint) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog AS $body$
DECLARE old_epoch bigint;
BEGIN
    IF wanted_id IS NULL OR wanted_epoch IS NULL OR wanted_epoch<=0 THEN
        RAISE EXCEPTION 'invalid recovery fence' USING ERRCODE='55000';
    END IF;
    -- Close-before-acquire survives a lost response or reordered operator retry.
    INSERT INTO runtime.recovery_pin_sets(recovery_set_id,epoch,state,released_at)
        VALUES(wanted_id,wanted_epoch,'RELEASED',clock_timestamp()) ON CONFLICT DO NOTHING;
    SELECT epoch INTO STRICT old_epoch FROM runtime.recovery_pin_sets
        WHERE recovery_set_id=wanted_id FOR UPDATE;
    IF old_epoch<>wanted_epoch THEN
        RAISE EXCEPTION 'recovery fence mismatch' USING ERRCODE='55000';
    END IF;
    UPDATE runtime.recovery_pin_sets SET state='RELEASED',released_at=coalesce(released_at,clock_timestamp())
        WHERE recovery_set_id=wanted_id;
    DELETE FROM runtime.recovery_pin_objects WHERE recovery_set_id=wanted_id;
END
$body$;
REVOKE ALL ON FUNCTION runtime.release_recovery_pins(uuid,bigint) FROM PUBLIC;
