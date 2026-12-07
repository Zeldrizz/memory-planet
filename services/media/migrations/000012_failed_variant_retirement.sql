ALTER TABLE app.variant_retirements ADD COLUMN reason text NOT NULL DEFAULT 'SUPERSEDED'
    CHECK(reason IN ('SUPERSEDED','FAILED_ATTEMPT'));
ALTER TABLE app.variant_retirements ALTER COLUMN manifest_id DROP NOT NULL;
ALTER TABLE app.variant_retirements ADD CONSTRAINT retirement_manifest_reason
    CHECK((reason='SUPERSEDED')=(manifest_id IS NOT NULL));
CREATE UNIQUE INDEX retirement_generation_reason ON app.variant_retirements(asset_id,generation,reason);
