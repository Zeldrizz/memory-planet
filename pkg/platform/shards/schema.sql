CREATE TABLE runtime.shard_identity (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  service text NOT NULL CHECK (service IN ('identity', 'memories', 'media', 'discovery', 'archives')),
  shard_id text NOT NULL UNIQUE,
  recovery_epoch uuid NOT NULL
);

CREATE TABLE runtime.bucket_routes (
  bucket integer PRIMARY KEY CHECK (bucket >= 0 AND bucket < 4096),
  shard_id text NOT NULL REFERENCES runtime.shard_identity (shard_id),
  generation bigint NOT NULL CHECK (generation > 0),
  recovery_epoch uuid NOT NULL,
  state text NOT NULL CHECK (state IN ('ACTIVE', 'FENCED'))
);

CREATE FUNCTION runtime.owner_bucket(owner_id uuid)
RETURNS integer
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
SET search_path = pg_catalog
AS $$
  SELECT get_byte(sha256(uuid_send(owner_id)), 0) * 16
       + get_byte(sha256(uuid_send(owner_id)), 1) / 16;
$$;

CREATE FUNCTION runtime.require_bucket(
  requested_bucket integer,
  requested_service text,
  requested_shard text,
  requested_generation bigint,
  requested_epoch uuid
)
RETURNS void
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, runtime, app
AS $$
BEGIN
  -- Keep the metadata locks through the caller's transaction. Fencing a bucket
  -- waits for in-flight work, and no new transaction may enter after fencing.
  PERFORM 1
  FROM runtime.shard_identity AS shard
  JOIN runtime.bucket_routes AS route ON route.shard_id = shard.shard_id
  CROSS JOIN app.runtime_control AS control
  CROSS JOIN runtime.recovery_barrier AS barrier
  WHERE shard.singleton
    AND control.singleton
    AND barrier.singleton
    AND barrier.phase NOT IN ('FROZEN', 'RESTORING')
    AND shard.service = requested_service
    AND shard.shard_id = requested_shard
    AND shard.recovery_epoch = requested_epoch
    AND route.bucket = requested_bucket
    AND route.generation = requested_generation
    AND route.recovery_epoch = requested_epoch
    AND route.state = 'ACTIVE'
    AND NOT control.restore_required
    AND control.recovery_epoch = requested_epoch
  FOR SHARE OF shard, route, control, barrier;

  IF NOT FOUND THEN
    RAISE EXCEPTION USING
      ERRCODE = '55000',
      MESSAGE = 'bucket_route_unavailable';
  END IF;
END;
$$;

REVOKE ALL ON FUNCTION runtime.owner_bucket(uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION runtime.require_bucket(integer, text, text, bigint, uuid) FROM PUBLIC;
