CREATE INDEX memories_storage_trash ON app.memories(owner_id,id) WHERE state='TRASHED';
