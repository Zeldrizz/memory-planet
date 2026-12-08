-- Recovery inventory reads only the buckets currently assigned to a primary.
-- Cached subjects and retained owner rows cannot expand its authoritative set.
ALTER TABLE app.owner_revisions ADD COLUMN owner_bucket integer
    GENERATED ALWAYS AS(runtime.owner_bucket(owner_id)) STORED;
CREATE INDEX owner_revisions_bucket_seek ON app.owner_revisions(owner_bucket,owner_id);
