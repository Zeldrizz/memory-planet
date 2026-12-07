-- Public profile versions do not authorize access. Terminal fences cannot be
-- cleared by a delayed profile/status response or a provisioning retry.
ALTER TABLE app.subjects ADD COLUMN profile_version bigint NOT NULL DEFAULT 0;
ALTER TABLE app.subjects ADD COLUMN tombstoned boolean NOT NULL DEFAULT false;
CREATE TABLE app.account_provisioning (
 workflow_id uuid PRIMARY KEY,
 owner_id uuid NOT NULL UNIQUE REFERENCES app.subjects(id),
 generation bigint NOT NULL CHECK(generation>0),
 recovery_epoch uuid NOT NULL,
 completed_at timestamptz NOT NULL DEFAULT now()
);
