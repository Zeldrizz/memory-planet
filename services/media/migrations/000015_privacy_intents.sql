CREATE TABLE app.privacy_intents (
    id uuid PRIMARY KEY,
    owner_id uuid NOT NULL REFERENCES app.storage_accounts(owner_id),
    action text NOT NULL CHECK (action IN ('MEDIA_ORIGINAL_PURGE')),
    targets jsonb NOT NULL,
    payload_digest text NOT NULL,
    envelope bytea NOT NULL,
    envelope_hash text NOT NULL CHECK (envelope_hash ~ '^[0-9a-f]{64}$'),
    state text NOT NULL DEFAULT 'PENDING' CHECK (state IN ('PENDING','DURABLE')),
    journal_reference text,
    created_at timestamptz NOT NULL DEFAULT now(),
    acknowledged_at timestamptz,
    CHECK (state<>'DURABLE' OR (journal_reference IS NOT NULL AND journal_reference=envelope_hash))
);
CREATE INDEX privacy_pending ON app.privacy_intents(created_at) WHERE state='PENDING';
