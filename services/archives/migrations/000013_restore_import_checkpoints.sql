CREATE TABLE app.restore_import_checkpoints (
 restore_id uuid NOT NULL,
 cursor text NOT NULL,
 entry_hash text NOT NULL,
 result_hash text NOT NULL,
 PRIMARY KEY(restore_id,cursor)
);
REVOKE ALL ON app.restore_import_checkpoints FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_import_checkpoints FROM mp_archives_runtime;
