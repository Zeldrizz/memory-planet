CREATE TABLE app.restore_import_library (
 restore_id uuid NOT NULL,
 workflow_id uuid NOT NULL,
 page_offset integer NOT NULL CHECK(page_offset>=0),
 request_hash text NOT NULL,
 record jsonb NOT NULL,
 PRIMARY KEY(restore_id,workflow_id,page_offset)
);
REVOKE ALL ON app.restore_import_library FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_import_library FROM mp_archives_runtime;
