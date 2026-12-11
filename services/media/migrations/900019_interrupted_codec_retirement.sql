ALTER TABLE app.variant_retirements DROP CONSTRAINT variant_retirements_reason_check;
ALTER TABLE app.variant_retirements ADD CONSTRAINT variant_retirements_reason_check
    CHECK (reason IN ('SUPERSEDED','FAILED_ATTEMPT','INTERRUPTED_ATTEMPT'));

CREATE INDEX retired_attempts ON app.blob_objects(retirement_id)
    WHERE state IN ('RETIRED','DELETE_CLAIMED') AND purpose='VARIANT';
