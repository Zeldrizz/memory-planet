-- Global reference data and scheduling scans do not belong to a user bucket.
-- Their transaction still pins the physical primary and recovery lineage.
CREATE FUNCTION runtime.require_shard(
  requested_service text,
  requested_shard text,
  requested_epoch uuid
)
RETURNS void
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, runtime, app
AS $$
BEGIN
  PERFORM 1
  FROM runtime.shard_identity AS shard
  CROSS JOIN app.runtime_control AS control
  CROSS JOIN runtime.recovery_barrier AS barrier
  WHERE shard.singleton AND control.singleton AND barrier.singleton
    AND shard.service = requested_service
    AND shard.shard_id = requested_shard
    AND shard.recovery_epoch = requested_epoch
    AND control.recovery_epoch = requested_epoch
    AND NOT control.restore_required
    AND barrier.phase NOT IN ('FROZEN', 'RESTORING')
  FOR SHARE OF shard, control, barrier;

  IF NOT FOUND THEN
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'shard_unavailable';
  END IF;
END;
$$;

REVOKE ALL ON FUNCTION runtime.require_shard(text, text, uuid) FROM PUBLIC;

-- This is a lead scan, not permission to change user rows. Every selected job
-- must subsequently enter require_bucket in its own owner transaction.
CREATE FUNCTION runtime.current_buckets(
  requested_service text,
  requested_shard text,
  requested_epoch uuid,
  requested_buckets integer[],
  requested_generations bigint[]
)
RETURNS TABLE (bucket integer)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, runtime
AS $$
  SELECT route.bucket
  FROM unnest(requested_buckets, requested_generations) AS expected(bucket, generation)
  JOIN runtime.bucket_routes AS route
    ON route.bucket = expected.bucket AND route.generation = expected.generation
  JOIN runtime.shard_identity AS shard
    ON shard.singleton AND shard.service = requested_service
    AND shard.shard_id = requested_shard AND shard.recovery_epoch = requested_epoch
  WHERE route.state = 'ACTIVE' AND route.recovery_epoch = requested_epoch
    AND cardinality(requested_buckets) BETWEEN 1 AND 64
    AND cardinality(requested_buckets) = cardinality(requested_generations);
$$;
REVOKE ALL ON FUNCTION runtime.current_buckets(text, text, uuid, integer[], bigint[]) FROM PUBLIC;
