CREATE TABLE app.account_deletions (
 workflow_id uuid PRIMARY KEY,
 owner_id uuid NOT NULL UNIQUE REFERENCES app.subjects(id),
 generation bigint NOT NULL CHECK(generation>0),
 recovery_epoch uuid NOT NULL,
 privacy_intent_id uuid NOT NULL REFERENCES app.privacy_intents(id),
 completed_at timestamptz,
 created_at timestamptz NOT NULL DEFAULT now()
);
