-- A restored source pin cannot protect a different destination namespace.
-- Keep its original inventory and a digest of the closed source obligation.
CREATE TABLE app.restore_source_pin_sets (
 restore_id uuid NOT NULL,
 recovery_set_id uuid NOT NULL,
 stamp jsonb NOT NULL,
 source_epoch bigint NOT NULL,
 object_count bigint NOT NULL,
 inventory_sha256 text NOT NULL,
 PRIMARY KEY(restore_id,recovery_set_id)
);
REVOKE ALL ON app.restore_source_pin_sets FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_source_pin_sets FROM mp_media_runtime;
