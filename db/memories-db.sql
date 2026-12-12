-- Каждый файл применяется к отдельной базе своего сервиса.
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

-- outbox_read возвращает отправителю до 32 событий за пакет. Публикация подтверждается после PubAck.
PREPARE outbox_read AS
  SELECT event_id, subject, body
  FROM app.outbox
  WHERE published_at IS NULL
  ORDER BY created_at, event_id
  LIMIT 32;

-- command_lookup возвращает сохранённый результат после проверки совпадения request_hash.
PREPARE command_lookup(uuid, text, text) AS
  SELECT request_hash, status, response
  FROM app.command_results
  WHERE actor_id = $1
    AND operation = $2
    AND idempotency_key = $3
    AND (expires_at > now() OR NOT finalized);

CREATE EXTENSION IF NOT EXISTS postgis;

-- Пользователи, дружба и действующие разрешения.
CREATE TABLE app.subjects (
  id uuid PRIMARY KEY,
  handle text,
  state text NOT NULL,
  generation bigint NOT NULL CHECK (generation > 0),
  version bigint NOT NULL CHECK (version > 0)
);

CREATE TABLE app.friendships (
  user_low_id uuid NOT NULL REFERENCES app.subjects (id),
  user_high_id uuid NOT NULL REFERENCES app.subjects (id),
  state text NOT NULL CHECK (state IN ('PENDING', 'ACCEPTED')),
  requested_by uuid NOT NULL,
  version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
  PRIMARY KEY (user_low_id, user_high_id),
  CHECK (user_low_id < user_high_id),
  CHECK (requested_by IN (user_low_id, user_high_id))
);

CREATE INDEX friendships_reverse
  ON app.friendships (user_high_id, state, user_low_id);

CREATE TABLE app.user_blocks (
  blocker_id uuid NOT NULL REFERENCES app.subjects (id),
  blocked_id uuid NOT NULL REFERENCES app.subjects (id),
  PRIMARY KEY (blocker_id, blocked_id),
  CHECK (blocker_id <> blocked_id)
);

CREATE INDEX blocks_reverse
  ON app.user_blocks (blocked_id, blocker_id);

-- Координатор Memories хранит решение до завершения обоих участников.
-- Это отдельные короткие транзакции, вне подготовленной транзакции пары.
CREATE TABLE app.relationship_transactions (
  command_id uuid PRIMARY KEY,
  actor_id uuid NOT NULL,
  peer_id uuid NOT NULL CHECK (peer_id <> actor_id),
  participants integer[] NOT NULL CHECK (cardinality(participants) BETWEEN 1 AND 2),
  request_hash bytea NOT NULL CHECK (octet_length(request_hash) = 32),
  decision text NOT NULL DEFAULT 'PREPARING'
    CHECK (decision IN ('PREPARING', 'COMMIT', 'ABORT')),
  created_at timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz,
  CHECK (finished_at IS NULL OR decision <> 'PREPARING')
);

CREATE INDEX relationship_transactions_unfinished
  ON app.relationship_transactions (created_at) WHERE finished_at IS NULL;

-- Участник сохраняет квитанцию в той же транзакции, что и изменение отношений.
-- После COMMIT PREPARED она видна даже при потере ответа координатору.
CREATE TABLE app.relationship_receipts (
  command_id uuid PRIMARY KEY,
  request_hash bytea NOT NULL CHECK (octet_length(request_hash) = 32)
);

PREPARE decide_relationship(uuid, text) AS
  UPDATE app.relationship_transactions SET decision = $2
  WHERE command_id = $1 AND decision = 'PREPARING' AND $2 IN ('COMMIT', 'ABORT')
  RETURNING decision;

-- Запрос к первичному узлу читателя. Обе ветви используют индекс своего конца дружбы.
-- Лимит включает одну дополнительную запись для следующей страницы владельцев.
PREPARE reader_owners(uuid, uuid, integer) AS
  SELECT peer_id
  FROM (
    SELECT user_high_id AS peer_id FROM app.friendships
    WHERE user_low_id = $1 AND state = 'ACCEPTED'
    UNION ALL
    SELECT user_low_id FROM app.friendships
    WHERE user_high_id = $1 AND state = 'ACCEPTED'
  ) AS peers
  WHERE $2 IS NULL OR peer_id > $2
  ORDER BY peer_id
  LIMIT ($3 + 1);

CREATE TABLE app.access_categories (
  id uuid PRIMARY KEY,
  owner_id uuid NOT NULL REFERENCES app.subjects (id),
  name text NOT NULL,
  version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
  is_private_system boolean NOT NULL DEFAULT FALSE,
  UNIQUE (owner_id, id),
  UNIQUE (owner_id, name)
);

CREATE TABLE app.audience_groups (
  id uuid PRIMARY KEY,
  owner_id uuid NOT NULL REFERENCES app.subjects (id),
  name text NOT NULL,
  version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
  UNIQUE (owner_id, id),
  UNIQUE (owner_id, name)
);

CREATE UNIQUE INDEX category_private
  ON app.access_categories (owner_id)
  WHERE is_private_system;

CREATE TABLE app.audience_group_members (
  owner_id uuid NOT NULL,
  group_id uuid NOT NULL,
  member_user_id uuid NOT NULL REFERENCES app.subjects (id),
  PRIMARY KEY (group_id, member_user_id),
  FOREIGN KEY (owner_id, group_id) REFERENCES app.audience_groups (owner_id, id) ON DELETE CASCADE
);

CREATE INDEX group_members_viewer
  ON app.audience_group_members (member_user_id, owner_id, group_id);

CREATE TABLE app.category_group_grants (
  owner_id uuid NOT NULL,
  category_id uuid NOT NULL,
  group_id uuid NOT NULL,
  PRIMARY KEY (category_id, group_id),
  FOREIGN KEY (owner_id, category_id) REFERENCES app.access_categories (owner_id, id) ON DELETE CASCADE,
  FOREIGN KEY (owner_id, group_id) REFERENCES app.audience_groups (owner_id, id) ON DELETE CASCADE
);

CREATE INDEX grants_group
  ON app.category_group_grants (group_id, category_id);

-- Воспоминания, теги и альбомы.
CREATE TABLE app.memories (
  id uuid PRIMARY KEY,
  owner_id uuid NOT NULL REFERENCES app.subjects (id),
  access_category_id uuid NOT NULL,
  state text NOT NULL CHECK (state IN ('DRAFT', 'PUBLISHED', 'TRASHED', 'PURGING', 'PURGED')),
  title text NOT NULL CHECK (char_length(title) <= 200),
  body_markdown text NOT NULL CHECK (char_length(body_markdown) <= 100000),
  approved_location geometry(point, 4326),
  version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
  lifecycle_generation bigint NOT NULL DEFAULT 1 CHECK (lifecycle_generation > 0),
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  capture_utc timestamptz,
  capture_details jsonb NOT NULL DEFAULT '{}',
  trashed_at timestamptz,
  purge_after timestamptz,
  search_document tsvector GENERATED ALWAYS AS (to_tsvector('simple',
                                                            COALESCE(title, '') || ' ' || COALESCE(body_markdown, ''))) STORED,
  UNIQUE (owner_id, id),
  FOREIGN KEY (owner_id, access_category_id) REFERENCES app.access_categories (owner_id, id),
  CHECK (state <> 'PUBLISHED' OR approved_location IS NOT NULL),
  CHECK (approved_location IS NULL
      OR (st_x(approved_location) BETWEEN -180 AND 180
      AND st_y(approved_location) BETWEEN -90 AND 90))
);

CREATE INDEX memories_owner
  ON app.memories (owner_id, state, created_at DESC, id DESC);

CREATE INDEX memories_category
  ON app.memories (access_category_id, state);

CREATE INDEX memories_geo
  ON app.memories USING gist (approved_location)
  WHERE state = 'PUBLISHED';

CREATE INDEX memories_search
  ON app.memories USING gin (search_document);

CREATE INDEX memories_purge
  ON app.memories (purge_after, id)
  WHERE state = 'TRASHED';

CREATE TABLE app.tags (
  id uuid PRIMARY KEY,
  owner_id uuid NOT NULL REFERENCES app.subjects (id),
  name text NOT NULL,
  version bigint NOT NULL DEFAULT 1,
  UNIQUE (owner_id, id),
  UNIQUE (owner_id, name)
);

CREATE TABLE app.memory_tags (
  owner_id uuid NOT NULL,
  memory_id uuid NOT NULL,
  tag_id uuid NOT NULL,
  PRIMARY KEY (memory_id, tag_id),
  FOREIGN KEY (owner_id, memory_id) REFERENCES app.memories (owner_id, id) ON DELETE CASCADE,
  FOREIGN KEY (owner_id, tag_id) REFERENCES app.tags (owner_id, id) ON DELETE CASCADE
);

CREATE INDEX memory_tags_reverse
  ON app.memory_tags (tag_id, memory_id);

CREATE TABLE app.collections (
  id uuid PRIMARY KEY,
  owner_id uuid NOT NULL REFERENCES app.subjects (id),
  title text NOT NULL,
  description text NOT NULL DEFAULT '',
  version bigint NOT NULL DEFAULT 1,
  UNIQUE (owner_id, id)
);

CREATE TABLE app.collection_memories (
  owner_id uuid NOT NULL,
  collection_id uuid NOT NULL,
  memory_id uuid NOT NULL,
  position bigint NOT NULL,
  PRIMARY KEY (collection_id, memory_id),
  FOREIGN KEY (owner_id, collection_id) REFERENCES app.collections (owner_id, id) ON DELETE CASCADE,
  FOREIGN KEY (owner_id, memory_id) REFERENCES app.memories (owner_id, id) ON DELETE CASCADE
);

CREATE INDEX collection_memories_memory
  ON app.collection_memories (memory_id, collection_id);

-- Вложения и согласование загрузки с Media.
CREATE TABLE app.attachments (
  asset_id uuid PRIMARY KEY,
  owner_id uuid NOT NULL,
  memory_id uuid NOT NULL,
  state text NOT NULL CHECK (state IN ('PENDING', 'STORED', 'READY', 'FAILED', 'DELETED')),
  version bigint NOT NULL DEFAULT 1,
  ordinal integer NOT NULL CHECK (ordinal >= 0),
  lifecycle_generation bigint NOT NULL DEFAULT 1 CHECK (lifecycle_generation > 0),
  processing_revision bigint NOT NULL DEFAULT 0 CHECK (processing_revision >= 0),
  descriptor jsonb NOT NULL DEFAULT '{}',
  UNIQUE (owner_id, memory_id, asset_id),
  FOREIGN KEY (owner_id, memory_id) REFERENCES app.memories (owner_id, id) ON DELETE CASCADE
);

CREATE INDEX attachments_memory
  ON app.attachments (memory_id, ordinal, asset_id);

CREATE TABLE app.upload_sagas (
  id uuid PRIMARY KEY,
  asset_id uuid NOT NULL UNIQUE,
  owner_id uuid NOT NULL,
  memory_id uuid NOT NULL,
  state text NOT NULL CHECK (state IN ('PENDING', 'BOUND', 'REJECTED', 'CANCELLED')),
  request_hash bytea NOT NULL CHECK (octet_length(request_hash) = 32),
  FOREIGN KEY (owner_id, memory_id, asset_id)
    REFERENCES app.attachments (owner_id, memory_id, asset_id)
);

CREATE INDEX upload_sagas_owner
  ON app.upload_sagas (owner_id, id);

CREATE INDEX upload_sagas_memory
  ON app.upload_sagas (memory_id, id);

-- Ограничения доступа и подтверждения независимого журнала.
CREATE TABLE app.privacy_intents (
  id uuid PRIMARY KEY,
  owner_id uuid NOT NULL REFERENCES app.subjects (id),
  action text NOT NULL,
  envelope bytea NOT NULL,
  digest bytea NOT NULL CHECK (octet_length(digest) = 32),
  state text NOT NULL DEFAULT 'PENDING' CHECK (state IN ('PENDING', 'DURABLE')),
  journal_reference text,
  created_at timestamptz NOT NULL DEFAULT now(),
  acknowledged_at timestamptz,
  CHECK ((state = 'DURABLE') = (journal_reference IS NOT NULL))
);

CREATE INDEX privacy_pending
  ON app.privacy_intents (created_at, id)
  WHERE state = 'PENDING';

CREATE INDEX privacy_owner
  ON app.privacy_intents (owner_id, id);

CREATE FUNCTION app.replace_category_grants(
    p_owner uuid,
    p_category uuid,
    p_groups uuid[],
    p_version bigint,
    p_intent uuid,
    p_envelope bytea,
    p_digest bytea
)
RETURNS uuid
LANGUAGE plpgsql
AS $$
BEGIN
  UPDATE app.access_categories
  SET version = version + 1
  WHERE id = p_category
    AND owner_id = p_owner
    AND version = p_version
    AND NOT is_private_system;

  IF NOT FOUND THEN
    RAISE EXCEPTION 'category version conflict'
      USING ERRCODE = 'P0001';
  END IF;

  IF cardinality(p_groups) > 100 OR EXISTS (
    SELECT 1
    FROM unnest(p_groups) AS chosen(id)
    LEFT JOIN app.audience_groups g
      ON g.id = chosen.id AND g.owner_id = p_owner
    WHERE g.id IS NULL
  ) THEN
    RAISE EXCEPTION 'foreign audience group'
      USING ERRCODE = '23514';
  END IF;

  DELETE FROM app.category_group_grants
  WHERE category_id = p_category AND owner_id = p_owner;

  INSERT INTO app.category_group_grants(owner_id, category_id, group_id)
  SELECT p_owner, p_category, id
  FROM (SELECT DISTINCT unnest(p_groups) AS id) AS selected;

  INSERT INTO app.privacy_intents(id, owner_id, action, envelope, digest)
  VALUES (p_intent, p_owner, 'CATEGORY_GRANTS_REPLACED', p_envelope, p_digest);

  RETURN p_intent;
END
$$;

-- Редакции пространственного индекса.
CREATE TABLE app.owner_revisions (
  owner_id uuid PRIMARY KEY REFERENCES app.subjects (id),
  generation bigint NOT NULL DEFAULT 1,
  recovery_epoch uuid NOT NULL,
  revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0)
);

CREATE TABLE app.projection_changes (
  owner_id uuid NOT NULL REFERENCES app.owner_revisions (owner_id),
  revision bigint NOT NULL,
  memory_id uuid NOT NULL,
  location geometry(point, 4326),
  PRIMARY KEY (owner_id, revision, memory_id)
);

-- Координатор передаёт актуальные статусы пользователей после проверки в Identity.
-- Без контекста доступ закрыт. Контекст действует только в текущей транзакции и не переносится через пул соединений.
CREATE FUNCTION app.live_subject(
    subject uuid
)
RETURNS boolean
LANGUAGE sql STABLE
AS $$
  SELECT CAST(COALESCE(NULLIF(current_setting('app.readable_owners', TRUE), ''), '[]') AS jsonb) ? CAST(subject AS text);
$$;

-- Категории вычисляются один раз для набора владельцев на физическом узле.
-- Условия дружбы и блокировки читаются из той же SQL-копии, что и категория.
CREATE FUNCTION app.visible_categories(viewer uuid, owners uuid[])
RETURNS TABLE (owner_id uuid, category_id uuid)
LANGUAGE sql STABLE
AS $$
  SELECT c.owner_id, c.id
  FROM app.access_categories AS c
  WHERE c.owner_id = ANY(owners) AND app.live_subject(viewer)
    AND app.live_subject(c.owner_id)
    AND (c.owner_id = viewer OR (
      NOT c.is_private_system
      AND EXISTS (
        SELECT 1 FROM app.friendships AS f
        WHERE (f.user_low_id, f.user_high_id) =
              (LEAST(viewer, c.owner_id), GREATEST(viewer, c.owner_id))
          AND f.state = 'ACCEPTED'
      )
      AND NOT EXISTS (
        SELECT 1 FROM app.user_blocks AS b
        WHERE (b.blocker_id, b.blocked_id) IN ((viewer, c.owner_id), (c.owner_id, viewer))
      )
      AND EXISTS (
        SELECT 1 FROM app.category_group_grants AS g
        JOIN app.audience_group_members AS gm
          ON gm.owner_id = g.owner_id AND gm.group_id = g.group_id
        WHERE g.owner_id = c.owner_id AND g.category_id = c.id
          AND gm.member_user_id = viewer
      )
    ));
$$;

CREATE FUNCTION app.can_view_memory(viewer uuid, m app.memories)
RETURNS boolean
LANGUAGE sql STABLE
AS $$
  SELECT (m.state = 'PUBLISHED' OR (m.owner_id = viewer AND m.state = 'DRAFT'))
    AND EXISTS (
      SELECT 1 FROM app.visible_categories(viewer, ARRAY[m.owner_id]) AS acl
      WHERE acl.category_id = m.access_category_id
    );
$$;

-- memory_read обслуживает S2C. Media проверяет ту же политику при Range и условном чтении файла.
PREPARE memory_read(uuid, uuid, uuid) AS
  SELECT id,
         owner_id,
         title,
         body_markdown,
         version,
         state,
         access_category_id,
         st_x(approved_location) AS longitude,
         st_y(approved_location) AS latitude,
         capture_utc,
         capture_details,
         m.created_at,
         m.updated_at,
         (SELECT COALESCE(array_agg(mt.tag_id ORDER BY mt.tag_id), ARRAY[]::uuid[])
          FROM app.memory_tags AS mt WHERE mt.memory_id = m.id) AS tag_ids,
         (SELECT COALESCE(array_agg(cm.collection_id ORDER BY cm.collection_id), ARRAY[]::uuid[])
          FROM app.collection_memories AS cm WHERE cm.memory_id = m.id) AS collection_ids,
         (SELECT COALESCE(jsonb_agg(a.descriptor ORDER BY a.ordinal, a.asset_id),
                          CAST('[]' AS jsonb))
          FROM app.attachments AS a
          WHERE a.memory_id = m.id AND (m.owner_id = $1 OR a.state = 'READY')) AS attachments
  FROM app.memories AS m
  WHERE m.owner_id = $3 AND id = $2 AND app.can_view_memory($1, m);

-- memory_list обслуживает S2L. Курсор привязан к пользователю и фильтрам и проверяется до SQL.
-- До вызова фильтры разбираются и проверяются по HTTP-контракту.
CREATE FUNCTION app.matches_memory_filters(
    viewer uuid,
    m app.memories,
    f jsonb
)
RETURNS boolean
LANGUAGE sql STABLE
AS $$
  SELECT
    (COALESCE(f ->> 'owner', 'all') = 'all'
           OR (f ->> 'owner' = 'me' AND m.owner_id = viewer)
           OR (f ->> 'owner' = 'friends' AND m.owner_id <> viewer))
         AND (f ->> 'author_id' IS NULL OR m.owner_id = CAST(f ->> 'author_id' AS uuid))
         AND (f ->> 'category_id' IS NULL
           OR m.access_category_id = CAST(f ->> 'category_id' AS uuid))
         AND (f ->> 'state' IS NULL OR lower(m.state) = f ->> 'state')
         AND (NULLIF(f ->> 'q', '') IS NULL
           OR m.search_document @@ websearch_to_tsquery('simple', f ->> 'q'))
         AND (f ->> 'date_from' IS NULL
           OR COALESCE(m.capture_utc, m.created_at) >= CAST(f ->> 'date_from' AS date))
         AND (f ->> 'date_to' IS NULL
           OR COALESCE(m.capture_utc, m.created_at) < CAST(f ->> 'date_to' AS date) + CAST('1 day' AS interval))
         AND (f ->> 'has_location' IS NULL
           OR (m.approved_location IS NOT NULL) = CAST(f ->> 'has_location' AS boolean))
         AND (f ->> 'tag_id' IS NULL
           OR EXISTS (SELECT 1
                      FROM app.memory_tags AS t
                      WHERE t.memory_id = m.id
                        AND t.tag_id = CAST(f ->> 'tag_id' AS uuid)))
         AND (f ->> 'collection_id' IS NULL
           OR EXISTS (SELECT 1
                      FROM app.collection_memories AS c
                      WHERE c.memory_id = m.id
                        AND c.collection_id = CAST(f ->> 'collection_id' AS uuid)))
         AND (f ->> 'media_kind' IS NULL
           OR EXISTS (SELECT 1
                      FROM app.attachments AS a
                      WHERE a.memory_id = m.id
                        AND a.state = 'READY'
                        AND a.descriptor ->> 'kind' = f ->> 'media_kind'));
$$;

-- Вызывается только для записи, права на которую уже проверены в этом запросе.
CREATE FUNCTION app.memory_cover(viewer uuid, target_memory uuid) RETURNS jsonb
  LANGUAGE sql STABLE STRICT AS $$
  SELECT jsonb_build_object('owner_id', a.owner_id, 'asset_id', a.asset_id,
                            'variant_id', v.item ->> 'id')
  FROM app.attachments AS a
  CROSS JOIN LATERAL jsonb_array_elements(a.descriptor -> 'variants')
    WITH ORDINALITY AS v(item, pos)
  WHERE a.memory_id = target_memory AND a.state = 'READY'
    AND v.item ->> 'role' = 'thumbnail'
    AND (a.owner_id = viewer OR v.item -> 'metadata_sanitized' = 'true'::jsonb)
  ORDER BY a.ordinal, a.asset_id, v.pos
  LIMIT 1;
$$;

-- Одинаковая формула используется при построении карты и раскрытии ячейки.
CREATE FUNCTION app.cell_index(pos double precision, low double precision, high double precision, cells integer)
  RETURNS integer LANGUAGE sql IMMUTABLE STRICT AS $$
  SELECT LEAST(cells - 1, GREATEST(0, floor(
    (pos - low) / GREATEST((high - low) / cells, 0.00000001)
  )::integer));
$$;

-- Границы и параметры ячейки извлекаются только из проверенного токена кластера.
PREPARE memory_list(uuid,
                    timestamptz,
                    uuid,
                    jsonb,
                    integer,
                    geometry,
                    integer,
                    integer,
                    integer,
                    integer,
                    uuid[]) AS
  WITH acl AS MATERIALIZED (SELECT * FROM app.visible_categories($1, $11))
  SELECT m.id,
         m.owner_id,
         title,
         "left"(body_markdown, 280) AS body_excerpt,
         version,
         state,
         created_at,
         st_x(approved_location) AS longitude,
         st_y(approved_location) AS latitude,
         app.memory_cover($1, m.id) AS cover
  FROM app.memories AS m
  JOIN acl ON (acl.owner_id, acl.category_id) = (m.owner_id, m.access_category_id)
  WHERE (m.state = 'PUBLISHED' OR (m.owner_id = $1 AND (
           m.state = 'DRAFT' OR (m.state = 'TRASHED' AND $4 ->> 'state' = 'trashed'))))
    AND m.owner_id = ANY($11)
    AND app.matches_memory_filters($1, m, $4)
    AND ($2 IS NULL OR (created_at, id) < ($2, $3))
    AND ($6 IS NULL
      OR (m.state = 'PUBLISHED'
      AND (m.approved_location && $6
           OR (st_xmax($6) > 180 AND m.approved_location && st_translate($6, -360, 0)))
      AND app.cell_index(
            st_x(m.approved_location) + CASE
              WHEN st_xmax($6) > 180 AND st_x(m.approved_location) < st_xmin($6)
                THEN 360 ELSE 0 END,
            st_xmin($6), st_xmax($6), $7
          ) = $9
      AND app.cell_index(st_y(m.approved_location), st_ymin($6), st_ymax($6), $8) = $10))
  ORDER BY created_at DESC, id DESC
  LIMIT ($5 + 1);

-- memory_map обслуживает S1. Права проверяются до агрегации, в том числе при заданном списке кандидатов.
-- Адаптер вычисляет положительное число ячеек по размерам области и масштабу кластеризации.
-- LIMIT не должен отбрасывать доступные записи из результата карты.
PREPARE memory_map(uuid,
                   double precision,
                   double precision,
                   double precision,
                   double precision,
                   integer,
                   integer,
                   jsonb,
                   uuid,
                   bigint,
                   bigint,
                   uuid,
                   uuid[],
                   uuid[]) AS
  WITH acl AS MATERIALIZED (SELECT * FROM app.visible_categories($1, $14)),
       proof AS (
           SELECT
             $13 IS NOT NULL
                  AND cardinality($13) <= 4096
                  AND CAST($8 ->> 'author_id' AS uuid) = $9
                  AND EXISTS (SELECT 1
                              FROM app.owner_revisions AS r
                              WHERE r.owner_id = $9
                                AND r.generation = $10
                                AND r.revision = $11
                                AND r.recovery_epoch = $12) AS usable
         ),
       visible AS (
           SELECT m.id, m.owner_id,
                  st_x(approved_location) + CASE
                    WHEN $2 > $4 AND st_x(approved_location) < $2 THEN 360 ELSE 0
                  END AS x, st_y(approved_location) AS y
           FROM app.memories AS m
           JOIN acl ON (acl.owner_id, acl.category_id) = (m.owner_id, m.access_category_id)
           WHERE state = 'PUBLISHED'
             AND m.owner_id = ANY($14)
             AND app.matches_memory_filters($1, m, $8)
             AND (NOT COALESCE((SELECT usable FROM proof), FALSE) OR m.id = ANY($13))
             AND (($2 <= $4 AND approved_location && st_makeenvelope($2, $3, $4, $5, 4326))
               OR ($2 > $4 AND (approved_location && st_makeenvelope($2, $3, 180, $5, 4326)
                            OR approved_location && st_makeenvelope(-180, $3, $4, $5, 4326))))
         ),
       cells AS (
           SELECT *,
                  app.cell_index(x, $2, $4 + CASE WHEN $2 > $4 THEN 360 ELSE 0 END, $6) AS cx,
                  app.cell_index(y, $3, $5, $7) AS cy
           FROM visible
           WHERE $6 > 0 AND $7 > 0
         ),
       grouped AS (
           SELECT cx, cy, count(*) AS memory_count, avg(x) AS longitude, avg(y) AS latitude,
                  min(id::text)::uuid AS representative_id,
                  CASE WHEN count(*) = 1 THEN min(owner_id::text)::uuid END AS single_owner_id
           FROM cells
           GROUP BY cx, cy
         )
    SELECT cx, cy, memory_count, longitude, latitude,
           CASE WHEN memory_count = 1 THEN representative_id END AS memory_id,
           single_owner_id AS owner_id,
           representative_id,
           app.memory_cover($1, representative_id) AS cover
    FROM grouped
    ORDER BY cx, cy;

-- memory_mutate создаёт одну запись в транзакции BEGIN/COMMIT вместе с command_results и outbox.
PREPARE memory_mutate(uuid, uuid, uuid, text, text, double precision, double precision) AS
  INSERT INTO app.memories (id,
                            owner_id,
                            access_category_id,
                            state,
                            title,
                            body_markdown,
                            approved_location)
  VALUES ($1, $2, $3, 'DRAFT', $4, $5, st_setsrid(st_makepoint($6, $7), 4326))
  RETURNING id, version;

PREPARE memory_publish(uuid, uuid, bigint) AS
  UPDATE app.memories
  SET state = 'PUBLISHED', version = version + 1, updated_at = now()
  WHERE id = $1
    AND owner_id = $2
    AND version = $3
    AND state = 'DRAFT'
    AND approved_location IS NOT NULL
    AND (btrim(body_markdown) <> '' OR EXISTS (
      SELECT 1 FROM app.attachments AS a
      WHERE a.memory_id = app.memories.id AND a.state = 'READY'
    ))
  RETURNING id, version;

PREPARE start_upload(uuid, uuid, uuid, uuid, bytea) AS
  WITH target AS MATERIALIZED (
    SELECT m.id, m.owner_id, m.lifecycle_generation, r.generation, r.recovery_epoch
    FROM app.memories AS m JOIN app.owner_revisions AS r ON r.owner_id = m.owner_id
    WHERE m.id = $4 AND m.owner_id = $3 AND app.can_view_memory($3, m)
    FOR SHARE OF m, r
  ), slot AS (
    INSERT INTO app.attachments (asset_id, owner_id, memory_id, state, ordinal)
    SELECT $2, owner_id, id, 'PENDING', 0 FROM target
    RETURNING asset_id, owner_id, memory_id, lifecycle_generation
  ), saga AS (
    INSERT INTO app.upload_sagas (id, asset_id, owner_id, memory_id, state, request_hash)
    SELECT $1, asset_id, owner_id, memory_id, 'PENDING', $5 FROM slot
    RETURNING id, asset_id
  )
  SELECT s.id AS upload_id, s.asset_id, t.owner_id, t.id AS memory_id,
         a.lifecycle_generation AS asset_generation, t.lifecycle_generation AS memory_generation,
         t.generation AS owner_generation, t.recovery_epoch
  FROM saga AS s JOIN slot AS a USING (asset_id) CROSS JOIN target AS t;

-- После сетевого вызова поколения из квитанции сверяются под короткой блокировкой.
PREPARE bind_upload(uuid, bytea, bigint, bigint, bigint, uuid) AS
  WITH current_slot AS MATERIALIZED (
    SELECT s.id FROM app.upload_sagas AS s
    JOIN app.attachments AS a ON a.asset_id = s.asset_id
    JOIN app.memories AS m ON m.id = s.memory_id AND m.owner_id = s.owner_id
    JOIN app.owner_revisions AS r ON r.owner_id = s.owner_id
    WHERE s.id = $1 AND s.request_hash = $2 AND s.state = 'PENDING'
      AND a.state = 'PENDING' AND a.lifecycle_generation = $3
      AND m.lifecycle_generation = $4 AND r.generation = $5 AND r.recovery_epoch = $6
      AND app.can_view_memory(s.owner_id, m)
    FOR SHARE OF a, m, r
  )
  UPDATE app.upload_sagas AS s SET state = 'BOUND'
  FROM current_slot AS c WHERE s.id = c.id AND s.state = 'PENDING'
  RETURNING s.id;

PREPARE replace_grants(uuid, uuid, uuid[], bigint, uuid, bytea, bytea) AS
  SELECT app.replace_category_grants($1, $2, $3, $4, $5, $6, $7);

PREPARE privacy_operation(uuid, uuid) AS
  SELECT id, state, journal_reference
  FROM app.privacy_intents
  WHERE owner_id = $1 AND id = $2;

PREPARE owner_revision(uuid) AS
  SELECT owner_id, generation, revision, recovery_epoch
  FROM app.owner_revisions
  WHERE owner_id = $1;

-- Вызов выполняется в той же транзакции, что и изменение записи с событием outbox.
-- Пустые координаты удаляют точку из индекса либо подтверждают отсутствие точки.
PREPARE record_projection_change(uuid, uuid, uuid) AS
  WITH changed AS (
           SELECT id,
                  CASE
                    WHEN state = 'PUBLISHED' THEN approved_location
                  END AS location
           FROM app.memories
           WHERE owner_id = $1 AND id = $2
         ),
       advanced AS (
           UPDATE app.owner_revisions
           SET revision = revision + 1
           WHERE owner_id = $1
             AND recovery_epoch = $3
             AND EXISTS (SELECT 1
                         FROM changed)
           RETURNING owner_id, revision
         )
    INSERT INTO app.projection_changes (owner_id, revision, memory_id, location)
    SELECT a.owner_id, a.revision, c.id, c.location
    FROM advanced AS a CROSS JOIN changed AS c
    RETURNING revision;

PREPARE memory_restore(uuid, uuid, bigint) AS
  UPDATE app.memories
  SET state = 'DRAFT',
      version = version + 1,
      access_category_id = (SELECT id
                            FROM app.access_categories
                            WHERE owner_id = $1 AND is_private_system),
      trashed_at = NULL,
      purge_after = NULL
  WHERE owner_id = $1
    AND id = $2
    AND version = $3
    AND state = 'TRASHED'
    AND purge_after > now()
  RETURNING id, version;

-- privacy_ack завершает операцию только после проверки квитанции журнала.
PREPARE privacy_ack(uuid, text, bytea) AS
  WITH acknowledged AS (
           UPDATE app.privacy_intents
           SET state = 'DURABLE', journal_reference = $2, acknowledged_at = now()
           WHERE id = $1 AND state = 'PENDING' AND digest = $3 AND NULLIF($2, '') IS NOT NULL
           RETURNING id, state
         ),
       completed AS (
           UPDATE app.command_results AS c
           SET finalized = TRUE,
               expires_at = GREATEST(expires_at, now() + CAST('24 hours' AS interval))
           FROM acknowledged AS a
           WHERE c.operation_id = a.id AND NOT finalized
           RETURNING c.operation_id
         )
    SELECT id, state FROM acknowledged
    UNION ALL
    SELECT id, state FROM app.privacy_intents
    WHERE id = $1 AND state = 'DURABLE' AND journal_reference = $2 AND digest = $3;

-- attachment_apply одной транзакцией сохраняет отметку inbox и новое состояние вложения.
PREPARE attachment_apply(uuid, uuid, uuid, bigint, bigint, uuid, jsonb) AS
  UPDATE app.attachments AS a
  SET state = 'READY',
      descriptor = $7,
      version = a.version + 1,
      processing_revision = $5
  FROM app.owner_revisions AS r
  WHERE a.asset_id = $1
    AND a.owner_id = $2
    AND a.memory_id = $3
    AND a.lifecycle_generation = $4
    AND a.processing_revision < $5
    AND a.state IN ('PENDING', 'STORED', 'READY')
    AND r.owner_id = a.owner_id
    AND r.recovery_epoch = $6
  RETURNING a.asset_id, a.version;

PREPARE projection_delta(uuid, bigint, bigint, uuid) AS
  SELECT r.generation,
         r.recovery_epoch,
         r.revision AS head,
         c.revision,
         c.memory_id,
         st_x(c.location) AS longitude,
         st_y(c.location) AS latitude
  FROM app.owner_revisions AS r
       LEFT JOIN LATERAL (SELECT revision, memory_id, location
                          FROM app.projection_changes
                          WHERE owner_id = r.owner_id AND revision > $2
                          ORDER BY revision, memory_id
                          LIMIT 129) AS c ON TRUE
  WHERE r.owner_id = $1 AND r.generation = $3 AND r.recovery_epoch = $4
  ORDER BY c.revision, c.memory_id;

PREPARE authorize_upload(uuid, uuid) AS
  SELECT s.id AS upload_id, s.asset_id, s.owner_id, s.memory_id,
         a.lifecycle_generation AS asset_generation,
         m.lifecycle_generation AS memory_generation, r.generation AS owner_generation,
         r.recovery_epoch, TRUE AS mutable
  FROM app.upload_sagas AS s
  JOIN app.memories AS m ON (m.owner_id, m.id) = (s.owner_id, s.memory_id)
  JOIN app.attachments AS a ON (a.owner_id, a.memory_id, a.asset_id) = (s.owner_id, s.memory_id, s.asset_id)
  JOIN app.owner_revisions AS r ON r.owner_id = s.owner_id
  WHERE s.id = $2
    AND s.owner_id = $1
    AND s.state = 'BOUND' AND a.state <> 'DELETED'
    AND app.can_view_memory($1, m);

-- authorize_content проверяет право до выдачи байтов для GET, HEAD, Range и условного запроса.
PREPARE authorize_content(uuid, uuid, uuid, uuid) AS
  SELECT a.asset_id,
         m.id AS memory_id,
         m.owner_id,
         s.id AS upload_id,
         a.lifecycle_generation AS asset_generation,
         m.lifecycle_generation,
         r.generation AS owner_generation,
         r.recovery_epoch,
         m.owner_id = $1 AS owner,
         v.item AS variant,
         a.descriptor ->> 'manifest_id' AS manifest_id,
         COALESCE(NULLIF(a.descriptor ->> 'display_name', ''), 'attachment') AS display_name
  FROM app.attachments AS a
       INNER JOIN app.memories AS m ON m.owner_id = a.owner_id AND m.id = a.memory_id
       INNER JOIN app.owner_revisions AS r ON r.owner_id = m.owner_id
       INNER JOIN app.upload_sagas AS s ON s.asset_id = a.asset_id
                                       AND s.state = 'BOUND'
       LEFT JOIN LATERAL (SELECT item
                          FROM jsonb_array_elements(COALESCE(a.descriptor -> 'variants',
                                                             CAST('[]' AS jsonb))) AS v (item)
                          WHERE item ->> 'id' = CAST($3 AS text)
                          LIMIT 1) AS v ON TRUE
  WHERE a.asset_id = $2 AND a.owner_id = $4
    AND a.state = 'READY'
    AND app.can_view_memory($1, m)
    AND (($3 IS NULL
      AND m.owner_id = $1
      AND a.descriptor -> 'original_available' = CAST('true' AS jsonb))
      OR ($3 IS NOT NULL
      AND v.item IS NOT NULL
      AND (m.owner_id = $1 OR v.item -> 'metadata_sanitized' = CAST('true' AS jsonb))));
