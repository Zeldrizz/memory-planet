-- A confirmation records an existing logical-to-physical mapping. It is not
-- an ACL and never makes a file readable, READY or billable by itself.
CREATE TABLE app.binding_receipts (
    asset_id uuid PRIMARY KEY REFERENCES app.physical_assets(id),
    memory_id uuid NOT NULL,
    owner_id uuid NOT NULL REFERENCES app.storage_accounts(owner_id),
    generation bigint NOT NULL CHECK (generation > 0),
    logical_revision bigint NOT NULL CHECK (logical_revision > 0),
    last_event_id uuid NOT NULL,
    recovery_epoch uuid NOT NULL,
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX binding_owner ON app.binding_receipts(owner_id,asset_id);
CREATE INDEX binding_memory ON app.binding_receipts(memory_id,asset_id);

CREATE FUNCTION app.guard_attachment_binding() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' AND (
        (NEW.asset_id,NEW.memory_id,NEW.owner_id,NEW.accepted_at) IS DISTINCT FROM
        (OLD.asset_id,OLD.memory_id,OLD.owner_id,OLD.accepted_at)
        OR (NEW.recovery_epoch=OLD.recovery_epoch
            AND (NEW.generation,NEW.logical_revision)<(OLD.generation,OLD.logical_revision))
    ) THEN
        RAISE EXCEPTION 'immutable attachment binding' USING ERRCODE='23514';
    END IF;
    IF NOT EXISTS(SELECT FROM app.physical_assets a WHERE a.id=NEW.asset_id
        AND a.owner_id=NEW.owner_id AND a.memory_id=NEW.memory_id
        AND a.generation=NEW.generation AND a.recovery_epoch=NEW.recovery_epoch) THEN
        RAISE EXCEPTION 'attachment binding lineage differs' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;$$;

CREATE TRIGGER attachment_binding BEFORE INSERT OR UPDATE ON app.binding_receipts
    FOR EACH ROW EXECUTE FUNCTION app.guard_attachment_binding();
REVOKE ALL ON FUNCTION app.guard_attachment_binding() FROM PUBLIC;
