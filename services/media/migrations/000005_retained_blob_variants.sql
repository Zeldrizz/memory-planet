-- A retained immutable original can back DOWNLOAD in multiple processing
-- generations. Logical variants stay distinct; blob lifetime is pinned by ID.
ALTER TABLE app.physical_variants DROP CONSTRAINT physical_variants_blob_id_key;
CREATE INDEX physical_variants_blob ON app.physical_variants(blob_id);
