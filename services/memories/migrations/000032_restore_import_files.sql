CREATE TABLE app.restore_import_files (
 restore_id uuid NOT NULL,
 workflow_id uuid NOT NULL,
 item_key uuid NOT NULL,
 file_key uuid NOT NULL,
 request_hash text NOT NULL,
 result_hash text NOT NULL,
 PRIMARY KEY(restore_id,workflow_id,item_key,file_key)
);
REVOKE ALL ON app.restore_import_files FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_import_files FROM mp_memories_runtime;
