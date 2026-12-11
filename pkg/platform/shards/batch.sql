-- A batch may read several owners on the same physical primary. Pin every
-- distinct bucket in a stable order before the caller can see any private row.
CREATE FUNCTION runtime.require_buckets(
  requested_buckets integer[],
  requested_service text,
  requested_shard text,
  requested_generations bigint[],
  requested_epoch uuid
)
RETURNS void
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, runtime
AS $$
DECLARE
  expected record;
BEGIN
  IF requested_buckets IS NULL OR requested_generations IS NULL
    OR cardinality(requested_buckets) NOT BETWEEN 1 AND 200
    OR cardinality(requested_buckets) IS DISTINCT FROM cardinality(requested_generations)
    OR array_position(requested_buckets, NULL) IS NOT NULL
    OR array_position(requested_generations, NULL) IS NOT NULL
  THEN
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'bucket_batch_unavailable';
  END IF;

  FOR expected IN
    SELECT DISTINCT bucket, generation
    FROM unnest(requested_buckets, requested_generations) AS pair(bucket, generation)
    ORDER BY bucket, generation
  LOOP
    PERFORM runtime.require_bucket(expected.bucket, requested_service,
      requested_shard, expected.generation, requested_epoch);
  END LOOP;
END;
$$;
REVOKE ALL ON FUNCTION runtime.require_buckets(integer[], text, text, bigint[], uuid) FROM PUBLIC;
