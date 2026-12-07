ALTER TABLE app.privacy_intents ADD COLUMN envelope bytea;
ALTER TABLE app.privacy_intents ADD COLUMN envelope_hash text;
ALTER TABLE app.privacy_intents ADD CONSTRAINT privacy_envelope_pair
 CHECK((envelope IS NULL)=(envelope_hash IS NULL));

CREATE TABLE app.account_deletions (
 id uuid PRIMARY KEY REFERENCES app.privacy_intents(id),
 owner_id uuid NOT NULL UNIQUE REFERENCES app.users(id),
 generation bigint NOT NULL CHECK(generation>0),
 recovery_epoch uuid NOT NULL,
 state text NOT NULL DEFAULT 'PENDING' CHECK(state IN('PENDING','SUCCEEDED')),
 available_at timestamptz NOT NULL DEFAULT now(),
 attempts integer NOT NULL DEFAULT 0 CHECK(attempts>=0),
 lease_token uuid,
 lease_until timestamptz,
 created_at timestamptz NOT NULL DEFAULT now(),
 completed_at timestamptz,
 CHECK((lease_token IS NULL)=(lease_until IS NULL))
);
CREATE INDEX account_deletions_pending ON app.account_deletions(available_at,id) WHERE state='PENDING';
CREATE TABLE app.account_deletion_participants (
 workflow_id uuid NOT NULL REFERENCES app.account_deletions(id),
 participant text NOT NULL CHECK(participant IN('memories','media','archives','discovery')),
 fenced boolean NOT NULL DEFAULT false,
 complete boolean NOT NULL DEFAULT false,
 acknowledged_at timestamptz,
 PRIMARY KEY(workflow_id,participant),
 CHECK(NOT complete OR fenced)
);
