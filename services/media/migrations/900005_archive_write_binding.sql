-- A physical attempt keeps its exact owner, workflow, blob and generation.
-- Scheduling and completion may progress without rebinding the external write.
CREATE FUNCTION app.guard_archive_write_binding() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (to_jsonb(NEW) - ARRAY['state','not_before']) IS DISTINCT FROM
       (to_jsonb(OLD) - ARRAY['state','not_before'])
       OR (OLD.state='SETTLED' AND NEW.state<>'SETTLED') THEN
        RAISE EXCEPTION 'immutable archive write binding' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER archive_write_binding BEFORE UPDATE ON app.archive_writes
    FOR EACH ROW EXECUTE FUNCTION app.guard_archive_write_binding();
CREATE TRIGGER import_file_write_binding BEFORE UPDATE ON app.import_file_writes
    FOR EACH ROW EXECUTE FUNCTION app.guard_archive_write_binding();
REVOKE ALL ON FUNCTION app.guard_archive_write_binding() FROM PUBLIC;
