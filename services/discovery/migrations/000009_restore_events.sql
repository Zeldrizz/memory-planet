CREATE TABLE runtime.restore_event_checkpoints (
 restore_id uuid PRIMARY KEY,
 record jsonb NOT NULL
);
REVOKE ALL ON runtime.restore_event_checkpoints FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON runtime.restore_event_checkpoints FROM mp_discovery_runtime;
CREATE TABLE runtime.restore_broker (
 restore_id uuid PRIMARY KEY,
 proof jsonb NOT NULL
);
REVOKE ALL ON runtime.restore_broker FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON runtime.restore_broker FROM mp_discovery_runtime;
