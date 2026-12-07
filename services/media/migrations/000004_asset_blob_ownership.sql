-- Include unpublished codec outputs in retirement; an interrupted attempt must
-- not orphan objects merely because its result never reached a public manifest.
ALTER TABLE app.blob_objects ADD COLUMN asset_id uuid REFERENCES app.physical_assets(id)
    DEFERRABLE INITIALLY DEFERRED;
CREATE INDEX blobs_asset ON app.blob_objects(asset_id,id) WHERE asset_id IS NOT NULL;
UPDATE app.blob_objects b SET asset_id=a.id FROM app.physical_assets a WHERE a.original_blob_id=b.id;
UPDATE app.blob_objects b SET asset_id=v.asset_id FROM app.physical_variants v WHERE v.blob_id=b.id;
