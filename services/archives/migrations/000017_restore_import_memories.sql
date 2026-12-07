CREATE TABLE app.restore_import_memories (
 restore_id uuid NOT NULL,
 workflow_id uuid NOT NULL,
 source_key uuid NOT NULL,
 request_hash text NOT NULL,
 result jsonb NOT NULL,
 PRIMARY KEY(restore_id,workflow_id,source_key)
);
REVOKE ALL ON app.restore_import_memories FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_import_memories FROM mp_archives_runtime;
