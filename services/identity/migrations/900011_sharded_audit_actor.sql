-- An audit event stays on its owner's primary. The actor is a historical
-- identifier and may live on a different primary.
ALTER TABLE app.audit_events DROP CONSTRAINT audit_events_actor_id_fkey;
