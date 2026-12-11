CREATE TABLE app.restore_archive_exports (
 restore_id uuid NOT NULL,
 workflow_id uuid NOT NULL,
 record jsonb NOT NULL,
 complete boolean NOT NULL,
 PRIMARY KEY(restore_id,workflow_id)
);
REVOKE ALL ON app.restore_archive_exports FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_archive_exports FROM mp_memories_runtime;
