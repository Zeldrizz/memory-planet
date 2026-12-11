-- Technical fencing only; each service keeps its own control row.
CREATE SCHEMA IF NOT EXISTS runtime;
CREATE TABLE runtime.recovery_barrier (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    database_id uuid NOT NULL DEFAULT gen_random_uuid(),
    epoch bigint NOT NULL DEFAULT 0 CHECK (epoch >= 0),
    recovery_set_id uuid,
    phase text NOT NULL DEFAULT 'OPEN' CHECK (phase IN ('OPEN','FROZEN','RELEASED')),
    accepted_at timestamptz,
    released_at timestamptz,
    CHECK ((epoch = 0 AND recovery_set_id IS NULL AND phase = 'OPEN')
        OR (epoch > 0 AND recovery_set_id IS NOT NULL AND phase <> 'OPEN'))
);
INSERT INTO runtime.recovery_barrier(singleton) VALUES (true);
REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON runtime.recovery_barrier FROM PUBLIC;
DO $body$
BEGIN
    EXECUTE format('REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON runtime.recovery_barrier FROM %I',
        regexp_replace(current_user, '_owner$', '_runtime'));
END
$body$;

-- The row lock lasts until the writer commits. Freeze takes the incompatible
-- lock and therefore cannot acknowledge while an earlier SQL write can commit.
-- BEFORE STATEMENT also guards empty DELETE/UPDATE, COPY and TRUNCATE.
CREATE FUNCTION runtime.enforce_recovery_barrier() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $body$
DECLARE current_phase text;
BEGIN
    SELECT phase INTO STRICT current_phase FROM runtime.recovery_barrier
        WHERE singleton FOR SHARE;
    IF current_phase = 'FROZEN' THEN
        RAISE EXCEPTION 'recovery barrier is closed' USING ERRCODE = '55000';
    END IF;
    RETURN NULL;
END
$body$;
REVOKE ALL ON FUNCTION runtime.enforce_recovery_barrier() FROM PUBLIC;

-- Called by the migration owner in the same transaction as every later DDL.
-- Runtime logins cannot remove triggers or exclude newly added tables.
CREATE FUNCTION runtime.install_recovery_guards() RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog AS $body$
DECLARE item record;
BEGIN
    FOR item IN
        SELECT c.oid, n.nspname, c.relname FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname IN ('app','runtime') AND c.relkind IN ('r','p')
          AND NOT (n.nspname = 'runtime' AND c.relname IN ('recovery_barrier','schema_migrations','recovery_pin_sets','recovery_pin_objects'))
    LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_trigger
            WHERE tgrelid = item.oid AND tgname = 'recovery_write_guard') THEN
            EXECUTE format('CREATE TRIGGER recovery_write_guard BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE ON %I.%I FOR EACH STATEMENT EXECUTE FUNCTION runtime.enforce_recovery_barrier()',
                item.nspname, item.relname);
        END IF;
    END LOOP;
END
$body$;
REVOKE ALL ON FUNCTION runtime.install_recovery_guards() FROM PUBLIC;
