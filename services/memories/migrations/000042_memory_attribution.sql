-- Ownership controls storage and access; authorship records who added a memory.
-- Missing historical evidence is kept unknown instead of guessing the owner.
ALTER TABLE app.memories ADD COLUMN created_by uuid REFERENCES app.subjects(id);
UPDATE app.memories m SET created_by=e.actor_id
FROM (
    SELECT DISTINCT ON (entity_id) entity_id,actor_id
    FROM app.audit_events
    WHERE entity_type='memory' AND action IN ('memory.created','memory.imported')
    ORDER BY entity_id,created_at,id
) e WHERE e.entity_id=m.id;

-- Keep the association even after an attachment has been removed. No content,
-- filenames, credentials or previous field values are copied into the journal.
ALTER TABLE app.audit_events ADD COLUMN memory_id uuid;
UPDATE app.audit_events SET memory_id=entity_id WHERE entity_type='memory';
UPDATE app.audit_events e SET memory_id=a.memory_id
FROM app.attachment_slots a WHERE e.entity_type='media' AND e.entity_id=a.id;
CREATE INDEX audit_memory ON app.audit_events(memory_id,created_at DESC,id DESC)
WHERE memory_id IS NOT NULL;

-- The upload finishes asynchronously, possibly after the idempotency receipt
-- expires. Preserve the initiating participant independently from the quota owner.
ALTER TABLE app.upload_sagas ADD COLUMN actor_id uuid REFERENCES app.subjects(id);
UPDATE app.upload_sagas s SET actor_id=i.actor_id
FROM app.idempotency_records i WHERE i.resource_id=s.id AND i.state IN ('PENDING','SUCCEEDED');
-- Older asynchronous callbacks recorded the storage owner as their actor.
-- Attribute these only when the original initiating receipt is still available.
UPDATE app.audit_events e SET actor_id=(
    SELECT s.actor_id FROM app.upload_sagas s WHERE s.asset_id=e.entity_id
) WHERE e.entity_type='media' AND e.action='attachment.bound';
