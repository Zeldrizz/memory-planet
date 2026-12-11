CREATE INDEX memories_purge_completion
    ON app.memories(runtime.owner_bucket(owner_id), purge_after, id)
    WHERE state='PURGING';

CREATE INDEX privacy_memory_purge
    ON app.privacy_intents(owner_id,(targets->>'memory_id'))
    WHERE action='MEMORY_PURGE' AND state='DURABLE';
