-- Apply each file to its service's separate database.
CREATE SCHEMA IF NOT EXISTS app;

CREATE TABLE app.command_results (
  actor_id uuid NOT NULL,
  operation text NOT NULL,
  idempotency_key text NOT NULL CHECK (char_length(idempotency_key) BETWEEN 1 AND 128),
  request_hash bytea NOT NULL CHECK (octet_length(request_hash) = 32),
  status integer NOT NULL CHECK (status BETWEEN 200 AND 599),
  response jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  expires_at timestamptz NOT NULL DEFAULT now() + CAST('24 hours' AS interval),
  finalized boolean NOT NULL DEFAULT TRUE,
  operation_id uuid,
  PRIMARY KEY (actor_id, operation, idempotency_key),
  CHECK (expires_at > created_at)
);

CREATE INDEX command_expiry
  ON app.command_results (expires_at);

CREATE INDEX command_pending_operation
  ON app.command_results (operation_id)
  WHERE NOT finalized;

CREATE TABLE app.outbox (
  event_id uuid PRIMARY KEY,
  subject text NOT NULL,
  body bytea NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  published_at timestamptz,
  CHECK (octet_length(body) <= 262144)
);

CREATE INDEX outbox_pending
  ON app.outbox (created_at, event_id)
  WHERE published_at IS NULL;

CREATE TABLE app.inbox (
  consumer text NOT NULL,
  event_id uuid NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);

-- outbox_read returns up to 32 events per publisher batch. Mark them published after PubAck.
PREPARE outbox_read AS
  SELECT event_id, subject, body
  FROM app.outbox
  WHERE published_at IS NULL
  ORDER BY created_at, event_id
  LIMIT 32;

-- command_lookup returns the saved result after verifying that request_hash matches.
PREPARE command_lookup(uuid, text, text) AS
  SELECT request_hash, status, response
  FROM app.command_results
  WHERE actor_id = $1
    AND operation = $2
    AND idempotency_key = $3
    AND (expires_at > now() OR NOT finalized);

-- Quotas, uploads, and files.
CREATE TABLE app.quotas (
  owner_id uuid PRIMARY KEY,
  limit_bytes bigint NOT NULL CHECK (limit_bytes >= 0),
  uses_default boolean NOT NULL DEFAULT TRUE,
  used_bytes bigint NOT NULL DEFAULT 0 CHECK (used_bytes >= 0),
  reserved_bytes bigint NOT NULL DEFAULT 0 CHECK (reserved_bytes >= 0),
  version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
  CHECK (used_bytes + reserved_bytes <= limit_bytes)
);

CREATE TABLE app.uploads (
  id uuid PRIMARY KEY,
  owner_id uuid NOT NULL REFERENCES app.quotas (owner_id),
  memory_id uuid NOT NULL,
  asset_id uuid NOT NULL UNIQUE,
  filename text NOT NULL CHECK (char_length(filename) BETWEEN 1 AND 255),
  kind text NOT NULL CHECK (kind IN ('IMAGE', 'VIDEO', 'AUDIO', 'ATTACHMENT')),
  part_size bigint NOT NULL CHECK (part_size >= 5242880),
  state text NOT NULL CHECK (state IN ('UPLOADING', 'COMPLETING', 'STORED', 'CANCELLED', 'FAILED')),
  expected_bytes bigint NOT NULL CHECK (expected_bytes > 0),
  expected_sha256 bytea NOT NULL CHECK (octet_length(expected_sha256) = 32),
  reservation_bytes bigint NOT NULL CHECK (reservation_bytes >= 0),
  object_key text NOT NULL UNIQUE,
  storage_id text,
  expires_at timestamptz NOT NULL,
  version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
  created_at timestamptz NOT NULL DEFAULT now(),
  CHECK (1 + (expected_bytes - 1) / part_size <= 10000),
  CHECK (state NOT IN ('STORED', 'CANCELLED', 'FAILED') OR reservation_bytes = 0)
);

CREATE INDEX uploads_owner
  ON app.uploads (owner_id, id);

CREATE INDEX uploads_expiry
  ON app.uploads (expires_at, id)
  WHERE state = 'UPLOADING';

CREATE INDEX uploads_completion_queue
  ON app.uploads (created_at, id)
  WHERE state = 'COMPLETING';

CREATE TABLE app.upload_parts (
  upload_id uuid NOT NULL REFERENCES app.uploads (id) ON DELETE CASCADE,
  part_number integer NOT NULL CHECK (part_number BETWEEN 1 AND 10000),
  bytes bigint NOT NULL CHECK (bytes > 0),
  etag text NOT NULL,
  sha256 bytea NOT NULL CHECK (octet_length(sha256) = 32),
  PRIMARY KEY (upload_id, part_number)
);

CREATE TABLE app.assets (
  id uuid PRIMARY KEY,
  owner_id uuid NOT NULL REFERENCES app.quotas (owner_id),
  memory_id uuid NOT NULL,
  object_key text NOT NULL UNIQUE,
  bytes bigint NOT NULL CHECK (bytes > 0),
  sha256 bytea NOT NULL CHECK (octet_length(sha256) = 32),
  state text NOT NULL CHECK (state IN ('STORED', 'VERIFYING', 'PROCESSING', 'READY', 'FAILED', 'DELETED')),
  verified_at timestamptz,
  version bigint NOT NULL DEFAULT 1,
  lifecycle_generation bigint NOT NULL DEFAULT 1 CHECK (lifecycle_generation > 0),
  descriptor jsonb,
  CHECK (state <> 'READY' OR (verified_at IS NOT NULL AND descriptor IS NOT NULL))
);

CREATE INDEX assets_owner
  ON app.assets (owner_id, id);

CREATE INDEX assets_memory
  ON app.assets (memory_id, id);

-- Attachment bindings and background jobs.
CREATE TABLE app.binding_receipts (
  asset_id uuid PRIMARY KEY REFERENCES app.uploads (asset_id),
  memory_id uuid NOT NULL,
  owner_id uuid NOT NULL,
  accepted_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX binding_owner
  ON app.binding_receipts (owner_id, asset_id);

CREATE INDEX binding_memory
  ON app.binding_receipts (memory_id, asset_id);

CREATE TABLE app.variants (
  id uuid PRIMARY KEY,
  asset_id uuid NOT NULL REFERENCES app.assets (id) ON DELETE CASCADE,
  role text NOT NULL,
  mime text NOT NULL,
  object_key text NOT NULL UNIQUE,
  bytes bigint NOT NULL CHECK (bytes > 0),
  sha256 bytea NOT NULL CHECK (octet_length(sha256) = 32),
  metadata_sanitized boolean NOT NULL DEFAULT FALSE
);

CREATE INDEX variants_asset
  ON app.variants (asset_id, role, id);

CREATE TABLE app.jobs (
  id uuid PRIMARY KEY,
  asset_id uuid NOT NULL REFERENCES app.assets (id),
  kind text NOT NULL,
  state text NOT NULL CHECK (state IN ('PENDING', 'RUNNING', 'DONE', 'FAILED')),
  attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  lease_until timestamptz,
  created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (asset_id, kind)
);

CREATE INDEX jobs_pending
  ON app.jobs (created_at, id)
  WHERE state = 'PENDING';

-- reserve_upload reserves space in one transaction with command_lookup, this UPDATE,
-- the upload INSERT, and command_results persistence. An INSERT failure rolls back the reservation.
PREPARE reserve_upload(uuid, bigint) AS
  UPDATE app.quotas
  SET reserved_bytes = reserved_bytes + $2, version = version + 1
  WHERE owner_id = $1 AND $2 > 0 AND used_bytes + reserved_bytes + $2 <= limit_bytes
  RETURNING owner_id, version;

PREPARE upload_state(uuid, uuid) AS
  SELECT u.id AS upload_id, u.asset_id, u.memory_id, u.state, 'MEDIA' AS purpose,
         u.expected_bytes, encode(u.expected_sha256, 'hex') AS expected_sha256,
         u.reservation_bytes, u.part_size, 1 + (u.expected_bytes - 1) / u.part_size AS part_count,
         u.expires_at, u.kind, u.filename,
         COALESCE((
           SELECT jsonb_agg(jsonb_build_object(
                    'part_number', p.part_number, 'bytes', p.bytes,
                    'etag', p.etag, 'sha256', encode(p.sha256, 'hex')
                  ) ORDER BY p.part_number)
           FROM app.upload_parts AS p WHERE p.upload_id = u.id
         ), '[]'::jsonb) AS parts,
         u.object_key, u.storage_id, u.version
  FROM app.uploads AS u
  WHERE u.owner_id = $1 AND u.id = $2;

-- The third parameter is the Completion body validated against OpenAPI.
-- The part list and checksum must match the original upload.
PREPARE request_upload_completion(uuid, uuid, jsonb) AS
  WITH manifest AS MATERIALIZED (
           SELECT part_number, bytes, etag, sha256
           FROM jsonb_to_recordset($3 -> 'parts')
             AS p(part_number integer, bytes bigint, etag text, sha256 text)
         ),
       summary AS (
           SELECT sum(bytes) AS total_bytes, count(*) AS part_count
           FROM manifest
           HAVING count(*) BETWEEN 1 AND 10000 AND count(*) = count(DISTINCT part_number)
         ),
       accepted AS (
           UPDATE app.uploads AS u
           SET state = 'COMPLETING', version = u.version + 1
           FROM summary
           WHERE u.owner_id = $1 AND u.id = $2 AND u.state = 'UPLOADING'
             AND u.expires_at > now() AND u.storage_id IS NOT NULL
             AND u.expected_bytes = summary.total_bytes
             AND summary.part_count = 1 + (u.expected_bytes - 1) / u.part_size
             AND NOT EXISTS (
               SELECT 1 FROM manifest AS p
               WHERE p.part_number NOT BETWEEN 1 AND summary.part_count
                  OR p.bytes <> CASE WHEN p.part_number = summary.part_count
                       THEN 1 + (u.expected_bytes - 1) % u.part_size ELSE u.part_size END
             )
             AND encode(u.expected_sha256, 'hex') = ($3 ->> 'expected_sha256')
           RETURNING u.id, u.version
         ),
       saved_parts AS (
           INSERT INTO app.upload_parts (upload_id, part_number, bytes, etag, sha256)
           SELECT a.id, p.part_number, p.bytes, p.etag, decode(p.sha256, 'hex')
           FROM accepted AS a CROSS JOIN manifest AS p
         )
  SELECT id, version FROM accepted;

-- The worker reads the accepted part list. Workers use separate queue partitions or a temporary job lease.
PREPARE read_completion(uuid) AS
  SELECT u.id,
         u.version,
         u.object_key,
         u.storage_id,
         u.expected_bytes,
         p.part_number,
         p.bytes,
         p.etag,
         p.sha256
  FROM app.uploads AS u INNER JOIN app.upload_parts AS p ON p.upload_id = u.id
  WHERE u.id = $1 AND u.state = 'COMPLETING'
  ORDER BY p.part_number;

-- complete_upload converts reserved bytes to committed usage and applies an allowed transition in one transaction.
PREPARE complete_upload(uuid, bigint, bigint) AS
  WITH locked AS MATERIALIZED (
           SELECT id, owner_id, expected_bytes, reservation_bytes
           FROM app.uploads
           WHERE id = $1 AND version = $2 AND state = 'COMPLETING' AND expected_bytes = $3
           FOR UPDATE
         ),
       converted AS (
           UPDATE app.quotas AS q
           SET reserved_bytes = q.reserved_bytes - l.reservation_bytes,
               used_bytes = q.used_bytes + l.expected_bytes,
               version = q.version + 1
           FROM locked AS l
           WHERE q.owner_id = l.owner_id
             AND q.reserved_bytes >= l.reservation_bytes
             AND l.reservation_bytes = l.expected_bytes
           RETURNING q.owner_id
         ),
       completed AS (
           UPDATE app.uploads AS u
           SET state = 'STORED', reservation_bytes = 0, version = u.version + 1
           FROM locked AS l INNER JOIN converted AS q ON q.owner_id = l.owner_id
           WHERE u.id = l.id
           RETURNING u.asset_id,
                     u.owner_id,
                     u.memory_id,
                     u.object_key,
                     u.expected_bytes,
                     u.expected_sha256
         ),
       created AS (
           INSERT INTO app.assets (id,
                                   owner_id,
                                   memory_id,
                                   object_key,
                                   bytes,
                                   sha256,
                                   state)
           SELECT asset_id,
                  owner_id,
                  memory_id,
                  object_key,
                  expected_bytes,
                  expected_sha256,
                  'STORED'
           FROM completed
           RETURNING id
         )
    INSERT INTO app.jobs (id, asset_id, kind, state)
    SELECT gen_random_uuid(), id, 'VERIFY', 'PENDING'
    FROM created
    RETURNING asset_id;

-- Abandoned uploads release exactly their own reservation. Completion and cancellation
-- are serialized on the upload row. The S3 reconciliation worker handles COMPLETING uploads.
PREPARE cancel_upload(uuid, uuid, boolean) AS
  WITH locked AS MATERIALIZED (
    SELECT id, owner_id, reservation_bytes FROM app.uploads
    WHERE owner_id = $1 AND id = $2 AND state = 'UPLOADING'
      AND (NOT $3 OR expires_at <= now())
    FOR UPDATE
  ), released AS (
    UPDATE app.quotas AS q
    SET reserved_bytes = q.reserved_bytes - u.reservation_bytes,
        version = q.version + 1
    FROM locked AS u
    WHERE q.owner_id = u.owner_id AND q.reserved_bytes >= u.reservation_bytes
    RETURNING q.owner_id
  )
  UPDATE app.uploads AS u
  SET state = 'CANCELLED', reservation_bytes = 0, version = u.version + 1
  FROM locked AS l JOIN released AS q ON q.owner_id = l.owner_id
  WHERE u.id = l.id
  RETURNING u.id;

-- process_file validates the file before READY. Commit inbox and outbox records with the state change.
PREPARE process_file(uuid, bigint, bytea, jsonb) AS
  WITH ready AS (
           UPDATE app.assets
           SET state = 'READY',
               verified_at = now(),
               version = version + 1,
               descriptor = $4
           WHERE id = $1
             AND version = $2
             AND sha256 = $3
             AND jsonb_typeof($4) = 'object'
             AND state IN ('STORED', 'VERIFYING', 'PROCESSING')
           RETURNING id, version
         ),
       finished AS (
           UPDATE app.jobs AS j
           SET state = 'DONE', lease_until = NULL
           FROM ready AS r
           WHERE j.asset_id = r.id AND j.kind = 'VERIFY'
           RETURNING j.id
         )
    SELECT id, version
    FROM ready;

PREPARE ready_asset(uuid, uuid, uuid, bigint) AS
  SELECT id, lifecycle_generation, version, descriptor
  FROM app.assets
  WHERE id = $1
    AND owner_id = $2
    AND memory_id = $3
    AND lifecycle_generation = $4
    AND state = 'READY';

PREPARE store_upload(uuid, text) AS
  UPDATE app.uploads
  SET storage_id = $2,
      version = version + CASE WHEN storage_id IS NULL THEN 1 ELSE 0 END
  WHERE id = $1 AND state = 'UPLOADING' AND NULLIF($2, '') IS NOT NULL
    AND (storage_id IS NULL OR storage_id = $2)
  RETURNING id, version;

PREPARE accept_binding(uuid, uuid, uuid) AS
  INSERT INTO app.binding_receipts (asset_id, memory_id, owner_id)
  SELECT asset_id, $2, $3
  FROM app.uploads
  WHERE asset_id = $1 AND memory_id = $2 AND owner_id = $3
  ON CONFLICT (asset_id) DO NOTHING;

-- Current Memories authorization is checked before the object is opened or a conditional response is returned.
PREPARE content_asset(uuid, uuid, uuid, uuid) AS
  SELECT a.id,
         COALESCE(v.object_key, a.object_key) AS object_key,
         COALESCE(v.sha256, a.sha256) AS sha256,
         COALESCE(v.bytes, a.bytes) AS bytes,
         v.mime
  FROM app.assets AS a LEFT JOIN app.variants AS v ON v.asset_id = a.id AND v.id = $4
  WHERE a.owner_id = $1
    AND a.memory_id = $2
    AND a.id = $3
    AND a.state = 'READY'
    AND ($4 IS NULL OR v.id IS NOT NULL);

-- When publishing attachments, Memories passes the memory ID in the path and up to ten file IDs.
-- A missing row or a state other than READY does not confirm readiness.
PREPARE inspect_assets(uuid, uuid, uuid[]) AS
  SELECT id AS asset_id, state
  FROM app.assets
  WHERE owner_id = $1 AND memory_id = $2 AND id = ANY($3)
    AND cardinality($3) BETWEEN 1 AND 10 AND state <> 'DELETED'
  ORDER BY id;

-- Install the local global policy version before serving the shard.
CREATE TABLE app.storage_policy (
  singleton boolean PRIMARY KEY DEFAULT TRUE CHECK (singleton),
  default_limit_bytes bigint NOT NULL CHECK (default_limit_bytes >= 0),
  version bigint NOT NULL CHECK (version > 0)
);

PREPARE admin_quota_snapshot(uuid[]) AS
  SELECT owners.id AS owner_id, COALESCE(q.limit_bytes, p.default_limit_bytes) AS limit_bytes,
         COALESCE(q.used_bytes, 0) AS committed_bytes, COALESCE(q.reserved_bytes, 0) AS reserved_bytes,
         COALESCE(q.uses_default, TRUE) AS uses_default, COALESCE(q.version, p.version) AS quota_version
  FROM unnest($1) AS owners(id) CROSS JOIN app.storage_policy AS p
  LEFT JOIN app.quotas AS q ON q.owner_id = owners.id
  WHERE cardinality($1) BETWEEN 1 AND 50;

-- Administrative command log. Read the outbox entry together with the command ID.
-- One administrative partition per service. A command retry retains the original entry ID.
CREATE TABLE app.admin_audit (
  id bigint PRIMARY KEY CHECK (id > 0),
  command_id uuid NOT NULL UNIQUE,
  actor_id uuid NOT NULL,
  target_id text NOT NULL,
  action text NOT NULL CHECK (action IN ('quota.override', 'quota.inherit', 'quota.default', 'quota.all')),
  reason text NOT NULL CHECK (char_length(reason) BETWEEN 1 AND 200),
  previous_limit_bytes bigint CHECK (previous_limit_bytes >= 0),
  limit_bytes bigint CHECK (limit_bytes >= 0),
  created_at timestamptz NOT NULL,
  CHECK (id % 2 = 1)
);

PREPARE admin_audit_page(bigint) AS
  SELECT id, actor_id, target_id, action, reason, previous_limit_bytes, limit_bytes, created_at
  FROM app.admin_audit
  WHERE $1 IS NULL OR id < $1
  ORDER BY id DESC
  LIMIT 51;
