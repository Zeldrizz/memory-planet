CREATE TABLE app.restore_runtime (
 restore_id uuid PRIMARY KEY,
 stamp jsonb NOT NULL,
 reconciled_at timestamptz NOT NULL DEFAULT now()
);
REVOKE ALL ON app.restore_runtime FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_runtime FROM mp_memories_runtime;
