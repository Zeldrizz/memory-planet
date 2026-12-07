CREATE TABLE app.restore_archive_closures (
 restore_id uuid NOT NULL,
 workflow_id uuid NOT NULL,
 record jsonb NOT NULL,
 complete boolean NOT NULL DEFAULT false,
 PRIMARY KEY(restore_id,workflow_id)
);
REVOKE ALL ON app.restore_archive_closures FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_archive_closures FROM mp_archives_runtime;
