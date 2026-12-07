CREATE TABLE app.restore_import_budgets (
 restore_id uuid NOT NULL,
 workflow_id uuid NOT NULL,
 item_key uuid NOT NULL,
 destination_epoch uuid NOT NULL,
 record jsonb NOT NULL,
 activated boolean NOT NULL DEFAULT false,
 PRIMARY KEY(restore_id,workflow_id,item_key),
 UNIQUE(workflow_id,item_key,destination_epoch)
);
REVOKE ALL ON app.restore_import_budgets FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_import_budgets FROM mp_archives_runtime;
