-- Immutable delivery-outcome agreement; no runtime command authority.
CREATE TABLE app.restore_economy_commands (
 restore_id uuid NOT NULL,
 command_id uuid NOT NULL,
 response jsonb NOT NULL,
 PRIMARY KEY(restore_id,command_id)
);
CREATE TABLE app.restore_economy_proof (
 restore_id uuid PRIMARY KEY,
 proof jsonb NOT NULL
);
REVOKE ALL ON app.restore_economy_commands,app.restore_economy_proof FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_economy_commands,app.restore_economy_proof FROM mp_memories_runtime;
