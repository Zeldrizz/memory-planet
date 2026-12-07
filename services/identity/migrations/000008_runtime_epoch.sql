-- A restored Identity database belongs to exactly one runtime generation.
ALTER TABLE app.runtime_control ADD COLUMN recovery_epoch uuid;
