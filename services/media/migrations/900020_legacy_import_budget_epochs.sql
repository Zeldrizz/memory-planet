CREATE TABLE app.legacy_import_budget_epochs (
    workflow_id uuid NOT NULL,
    item_key uuid NOT NULL,
    admission_epoch uuid NOT NULL,
    destination_epoch uuid NOT NULL,
    PRIMARY KEY (workflow_id,item_key),
    FOREIGN KEY (workflow_id,item_key) REFERENCES app.import_item_budgets(workflow_id,item_key),
    CHECK (admission_epoch<>destination_epoch)
);
REVOKE ALL ON app.legacy_import_budget_epochs FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.legacy_import_budget_epochs FROM mp_media_runtime;
