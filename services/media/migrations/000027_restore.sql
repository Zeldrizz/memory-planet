-- Restore is an operator capability, never a runtime session setting alone.
ALTER TABLE runtime.recovery_barrier DROP CONSTRAINT recovery_barrier_phase_check;
ALTER TABLE runtime.recovery_barrier ADD CONSTRAINT recovery_barrier_phase_check
    CHECK (phase IN ('OPEN','FROZEN','RELEASED','RESTORING'));
ALTER TABLE runtime.recovery_barrier
    ADD COLUMN restore_id uuid,
    ADD COLUMN restore_database text,
    ADD COLUMN source_database text,
    ADD COLUMN restore_epoch uuid,
    ADD COLUMN restore_started_at timestamptz,
    ADD COLUMN replay_digest text,
    ADD COLUMN replay_count bigint,
    ADD COLUMN replay_verified_at timestamptz;

CREATE OR REPLACE FUNCTION runtime.enforce_recovery_barrier() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $body$
DECLARE gate runtime.recovery_barrier%ROWTYPE;
BEGIN
    SELECT * INTO STRICT gate FROM runtime.recovery_barrier WHERE singleton FOR SHARE;
    IF gate.phase IN ('FROZEN','RESTORING') THEN
        IF gate.phase = 'RESTORING' AND gate.restore_id IS NOT NULL
           AND gate.restore_database = current_database()
           AND gate.source_database <> current_database()
           AND current_setting('memoryplanet.restore_id',true) = gate.restore_id::text
           AND pg_has_role(session_user, current_user, 'MEMBER') THEN
            RETURN NULL;
        END IF;
        RAISE EXCEPTION 'recovery barrier is closed' USING ERRCODE = '55000';
    END IF;
    RETURN NULL;
END
$body$;
REVOKE ALL ON FUNCTION runtime.enforce_recovery_barrier() FROM PUBLIC;

CREATE TABLE IF NOT EXISTS app.privacy_replays (
 event_id uuid PRIMARY KEY,
 envelope_digest text NOT NULL,
 applied_at timestamptz NOT NULL DEFAULT now()
);
