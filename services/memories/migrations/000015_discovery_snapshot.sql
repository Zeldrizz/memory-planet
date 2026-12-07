CREATE INDEX memories_projection_page ON app.memories(owner_id,id) WHERE state='PUBLISHED';
