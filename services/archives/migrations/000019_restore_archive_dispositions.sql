CREATE TABLE app.restore_archive_dispositions (
 restore_id uuid NOT NULL,
 workflow_id uuid NOT NULL,
 record jsonb NOT NULL,
 PRIMARY KEY(restore_id,workflow_id)
);
REVOKE ALL ON app.restore_archive_dispositions FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_archive_dispositions FROM mp_archives_runtime;
