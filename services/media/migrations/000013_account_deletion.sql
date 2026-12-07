-- Identity owns the public privacy operation. Media stores its exact durable
-- journal receipt; physical deletion cannot run using just a tombstone/event.
CREATE TABLE app.account_deletions (
    workflow_id uuid PRIMARY KEY,
    owner_id uuid NOT NULL UNIQUE REFERENCES app.storage_accounts(owner_id),
    generation bigint NOT NULL CHECK (generation>0),
    recovery_epoch uuid NOT NULL,
    journal_reference text CHECK (journal_reference ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    CHECK (completed_at IS NULL OR journal_reference IS NOT NULL)
);
