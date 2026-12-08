-- Routing columns let scheduling inspect a bounded set of bucket heads without
-- walking a service-wide pending queue or the spatial point index.
ALTER TABLE app.owner_segments ADD COLUMN owner_bucket integer
  GENERATED ALWAYS AS (runtime.owner_bucket(owner_id)) STORED;
CREATE INDEX owner_segments_bucket_pending
  ON app.owner_segments (owner_bucket, retry_after, owner_id)
  WHERE dirty AND NOT tombstoned;

ALTER TABLE app.inventory_cursor
  ADD COLUMN lease_id uuid,
  ADD COLUMN lease_until timestamptz,
  ADD CONSTRAINT inventory_lease_pair CHECK ((lease_id IS NULL) = (lease_until IS NULL));

CREATE TABLE app.projection_gc (
  owner_id uuid NOT NULL REFERENCES app.owner_segments(owner_id),
  build_id uuid NOT NULL,
  queued_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  owner_bucket integer GENERATED ALWAYS AS (runtime.owner_bucket(owner_id)) STORED,
  PRIMARY KEY (owner_id, build_id)
);
CREATE INDEX projection_gc_bucket ON app.projection_gc (owner_bucket, queued_at, owner_id, build_id);

-- Every writer, including deletion and the isolated restore workflow, retires
-- obsolete builds in the same transaction that changes the published pointers.
CREATE FUNCTION app.queue_retired_builds()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, app
AS $$
BEGIN
  INSERT INTO app.projection_gc (owner_id, build_id)
  SELECT NEW.owner_id, builds.id
  FROM (VALUES (OLD.current_build), (OLD.build_id)) AS builds(id)
  WHERE builds.id IS NOT NULL
    AND (NEW.tombstoned OR (
      builds.id IS DISTINCT FROM NEW.current_build
      AND builds.id IS DISTINCT FROM NEW.build_id
    ))
    AND EXISTS (
      SELECT FROM app.candidate_points
      WHERE owner_id=NEW.owner_id AND build_id=builds.id
    )
  ON CONFLICT DO NOTHING;
  RETURN NEW;
END;
$$;
REVOKE ALL ON FUNCTION app.queue_retired_builds() FROM PUBLIC;
CREATE TRIGGER owner_segment_retirement
  AFTER UPDATE ON app.owner_segments
  FOR EACH ROW EXECUTE FUNCTION app.queue_retired_builds();

-- Existing obsolete data is discovered once by the migration, never by each
-- worker poll. The normal runtime path only reads this small durable queue.
INSERT INTO app.projection_gc (owner_id, build_id)
SELECT DISTINCT points.owner_id, points.build_id
FROM app.candidate_points AS points
JOIN app.owner_segments AS segment USING (owner_id)
WHERE segment.tombstoned OR (
  points.build_id IS DISTINCT FROM segment.current_build
  AND points.build_id IS DISTINCT FROM segment.build_id
);
