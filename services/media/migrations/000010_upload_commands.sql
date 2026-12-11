-- Keep command identity separate from physical upload state. A lost HTTP
-- response must not renew twice or accept another payload under the same key.
CREATE TABLE app.upload_commands (
    owner_id uuid NOT NULL REFERENCES app.storage_accounts(owner_id),
    upload_id uuid NOT NULL REFERENCES app.upload_sessions(id),
    action text NOT NULL CHECK(action IN ('complete','renew')),
    key_hash bytea NOT NULL CHECK(octet_length(key_hash)=32),
    request_hash bytea NOT NULL CHECK(octet_length(request_hash)=32),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(owner_id,upload_id,action,key_hash)
);
