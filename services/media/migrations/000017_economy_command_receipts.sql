CREATE TABLE app.economy_commands (
    id uuid PRIMARY KEY,
    owner_id uuid NOT NULL REFERENCES app.storage_accounts(owner_id),
    admission_hash bytea NOT NULL CHECK (octet_length(admission_hash)=32),
    receipt jsonb NOT NULL,
    recovery_epoch uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
