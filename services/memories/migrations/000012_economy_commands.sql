CREATE TABLE app.economy_commands (
    id uuid PRIMARY KEY,
    asset_id uuid NOT NULL REFERENCES app.attachment_slots(id),
    owner_id uuid NOT NULL REFERENCES app.subjects(id),
    admission jsonb NOT NULL,
    admission_hash text NOT NULL,
    state text NOT NULL DEFAULT 'PENDING' CHECK (state IN ('PENDING','SUCCEEDED','FAILED')),
    receipt jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz
);
CREATE UNIQUE INDEX economy_command_pending ON app.economy_commands(asset_id) WHERE state='PENDING';
