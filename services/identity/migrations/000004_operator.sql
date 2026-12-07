CREATE TABLE app.operator_commands (
 principal text NOT NULL,
 command_id uuid NOT NULL,
 request jsonb NOT NULL,
 result jsonb,
 created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(principal,command_id)
);
