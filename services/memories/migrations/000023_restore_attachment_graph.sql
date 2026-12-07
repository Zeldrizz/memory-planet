-- Complete logical/physical agreement is operator-owned, not a runtime grant.
CREATE TABLE app.restore_attachment_graph (
 restore_id uuid PRIMARY KEY,
 proof jsonb NOT NULL,
 verified_at timestamptz NOT NULL DEFAULT now()
);
REVOKE ALL ON app.restore_attachment_graph FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_attachment_graph FROM mp_memories_runtime;
