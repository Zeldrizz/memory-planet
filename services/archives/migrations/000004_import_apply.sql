ALTER TABLE app.workflows ADD COLUMN apply_round bigint NOT NULL DEFAULT 0;
ALTER TABLE app.import_items ADD COLUMN applied_round bigint NOT NULL DEFAULT 0;
CREATE TABLE app.import_item_files (
 workflow_id uuid NOT NULL,
 item_key uuid NOT NULL,
 file_key uuid NOT NULL,
 upload_id uuid NOT NULL UNIQUE,
 asset_id uuid NOT NULL UNIQUE,
 memory_id uuid NOT NULL,
 preparation jsonb NOT NULL,
 stored boolean NOT NULL DEFAULT false,
 PRIMARY KEY(workflow_id,item_key,file_key),
 FOREIGN KEY(workflow_id,item_key) REFERENCES app.import_items(workflow_id,source_key)
);
