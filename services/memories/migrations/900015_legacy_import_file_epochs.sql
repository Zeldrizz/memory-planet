CREATE TABLE app.legacy_import_file_epochs (
    upload_id uuid PRIMARY KEY REFERENCES app.upload_sagas(id),
    admission_epoch uuid NOT NULL,
    destination_epoch uuid NOT NULL,
    CHECK (admission_epoch<>destination_epoch)
);
REVOKE ALL ON app.legacy_import_file_epochs FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.legacy_import_file_epochs FROM mp_memories_runtime;
