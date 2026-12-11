-- An offline transfer can load an asset and its retained variant in one
-- transaction. Ordinary asset updates still check this reference immediately.
ALTER TABLE app.physical_assets
    ALTER CONSTRAINT physical_assets_economy_variant_id_fkey DEFERRABLE INITIALLY IMMEDIATE;
