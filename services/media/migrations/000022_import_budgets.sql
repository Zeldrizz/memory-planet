CREATE TABLE app.import_item_budgets (
 workflow_id uuid NOT NULL REFERENCES app.archive_workflows(id),
 item_key uuid NOT NULL,
 owner_id uuid NOT NULL REFERENCES app.storage_accounts(owner_id),
 request_hash bytea NOT NULL CHECK(octet_length(request_hash)=32),
 reserved_bytes bigint NOT NULL CHECK(reserved_bytes>=0),
 remaining_bytes bigint NOT NULL CHECK(remaining_bytes BETWEEN 0 AND reserved_bytes),
 closed boolean NOT NULL DEFAULT false,
 PRIMARY KEY(workflow_id,item_key)
);
CREATE INDEX import_budgets_owner ON app.import_item_budgets(owner_id) WHERE NOT closed;
CREATE TABLE app.import_budget_files (
 workflow_id uuid NOT NULL,
 item_key uuid NOT NULL,
 file_key uuid NOT NULL,
 input jsonb NOT NULL,
 reservation_bytes bigint NOT NULL CHECK(reservation_bytes>0),
 upload_id uuid UNIQUE,
 PRIMARY KEY(workflow_id,item_key,file_key),
 FOREIGN KEY(workflow_id,item_key) REFERENCES app.import_item_budgets(workflow_id,item_key)
);
-- Originals remain ordinary Media assets; workflow close cannot delete a file
-- already transferred to a visible memory merely because it came from an import.
