CREATE TABLE app.import_file_continuations (
 restore_id uuid NOT NULL,
 workflow_id uuid NOT NULL,
 item_key uuid NOT NULL,
 file_key uuid NOT NULL,
 destination_epoch uuid NOT NULL,
 record jsonb NOT NULL,
 activated boolean NOT NULL DEFAULT false,
 PRIMARY KEY(restore_id,workflow_id,item_key,file_key),
 UNIQUE(workflow_id,item_key,file_key,destination_epoch)
);
REVOKE ALL ON app.import_file_continuations FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.import_file_continuations FROM mp_archives_runtime;
ALTER TABLE app.restore_import_checkpoints ADD COLUMN materialized_hash text;
