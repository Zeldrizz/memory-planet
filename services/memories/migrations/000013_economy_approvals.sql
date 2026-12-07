CREATE TABLE app.economy_approvals (
    id uuid PRIMARY KEY REFERENCES app.economy_commands(id),
    admission_hash text NOT NULL,
    accepted boolean NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
