-- Admission serializes cancel against multipart completion. Storage cleanup is
-- forbidden until Memories durably closes the logical attachment.
CREATE TABLE app.upload_cancellations (
    id uuid PRIMARY KEY,
    upload_id uuid NOT NULL UNIQUE REFERENCES app.upload_sessions(id),
    owner_id uuid NOT NULL REFERENCES app.storage_accounts(owner_id),
    action jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
