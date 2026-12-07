ALTER TABLE app.storage_accounts ADD COLUMN usage_revision bigint NOT NULL DEFAULT 1 CHECK(usage_revision>0);

-- Physical state transitions change breakdowns even without freeing any bytes.
-- Existing writers lock the owner before touching the blob/asset ledger.
CREATE FUNCTION app.advance_usage_from_blob() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE app.storage_accounts SET usage_revision=usage_revision+1 WHERE owner_id=coalesce(NEW.owner_id,OLD.owner_id);
    RETURN NULL;
END $$;
CREATE TRIGGER usage_blob_insert_delete AFTER INSERT OR DELETE ON app.blob_objects
    FOR EACH ROW EXECUTE FUNCTION app.advance_usage_from_blob();
CREATE TRIGGER usage_blob_change AFTER UPDATE OF state,accounted_bytes,purpose,expected_bytes,asset_id ON app.blob_objects
    FOR EACH ROW EXECUTE FUNCTION app.advance_usage_from_blob();
CREATE TRIGGER usage_asset_insert_delete AFTER INSERT OR DELETE ON app.physical_assets
    FOR EACH ROW EXECUTE FUNCTION app.advance_usage_from_blob();
CREATE TRIGGER usage_asset_mapping AFTER UPDATE OF memory_id,original_blob_id ON app.physical_assets
    FOR EACH ROW EXECUTE FUNCTION app.advance_usage_from_blob();
CREATE FUNCTION app.advance_usage_from_quota() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.usage_revision=OLD.usage_revision+1;
    RETURN NEW;
END $$;
CREATE TRIGGER usage_quota_change BEFORE UPDATE OF limit_bytes,committed_bytes,reserved_bytes,tombstoned,generation ON app.storage_accounts
    FOR EACH ROW EXECUTE FUNCTION app.advance_usage_from_quota();
CREATE INDEX physical_assets_memory ON app.physical_assets(owner_id,memory_id,id);
CREATE INDEX blob_objects_usage ON app.blob_objects(owner_id,asset_id) WHERE accounted_bytes>0;
