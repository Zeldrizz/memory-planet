CREATE TABLE app.quota_commands (
    id uuid PRIMARY KEY,
    binding_hash bytea NOT NULL CHECK(octet_length(binding_hash)=32),
    receipt jsonb NOT NULL,
    recovery_epoch uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
