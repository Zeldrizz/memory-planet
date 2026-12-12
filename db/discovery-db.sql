-- Каждый файл применяется к отдельной базе своего сервиса.
CREATE SCHEMA IF NOT EXISTS app;

CREATE TABLE app.inbox (
  consumer text NOT NULL,
  event_id uuid NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);

CREATE EXTENSION IF NOT EXISTS postgis;

-- Редакции индекса и пространственные кандидаты.
CREATE TABLE app.owner_segments (
  owner_id uuid PRIMARY KEY,
  generation bigint NOT NULL CHECK (generation > 0),
  revision bigint NOT NULL CHECK (revision >= 0),
  recovery_epoch uuid NOT NULL,
  tombstoned boolean NOT NULL DEFAULT FALSE,
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE app.candidate_points (
  owner_id uuid NOT NULL REFERENCES app.owner_segments (owner_id) ON DELETE CASCADE,
  memory_id uuid NOT NULL,
  location geometry(point, 4326) NOT NULL,
  revision bigint NOT NULL CHECK (revision > 0),
  PRIMARY KEY (owner_id, memory_id),
  CHECK (st_x(location) BETWEEN -180 AND 180 AND st_y(location) BETWEEN -90 AND 90)
);

CREATE INDEX candidates_geo
  ON app.candidate_points USING gist (location);

-- Справочник городов.
CREATE TABLE app.cities (
  geoname_id bigint PRIMARY KEY,
  name text NOT NULL,
  country_code text NOT NULL,
  location geometry(point, 4326) NOT NULL,
  population bigint NOT NULL CHECK (population >= 0)
);

CREATE INDEX cities_name
  ON app.cities ((lower(name)) text_pattern_ops);

CREATE INDEX cities_geo
  ON app.cities USING gist (location);

-- Вызывающий код экранирует специальные символы LIKE в нормализованном поисковом запросе.
PREPARE find_cities(text) AS
  SELECT geoname_id,
         name,
         country_code,
         st_x(location) AS longitude,
         st_y(location) AS latitude
  FROM app.cities
  WHERE lower(name) LIKE $1 || '%'
  ORDER BY population DESC, geoname_id
  LIMIT 10;

-- find_candidates возвращает пригодный результат только при совпадении generation, revision и epoch и при complete=true.
PREPARE find_candidates(uuid,
                        bigint,
                        bigint,
                        uuid,
                        double precision,
                        double precision,
                        double precision,
                        double precision) AS
  SELECT o.owner_id,
         o.generation,
         o.revision,
         o.recovery_epoch,
         cardinality(c.ids) <= 4096 AS complete,
         (c.ids)[1:4096] AS ids
  FROM app.owner_segments AS o
       CROSS JOIN LATERAL (SELECT ARRAY(SELECT p.memory_id
                                        FROM app.candidate_points AS p
                                        WHERE p.owner_id = o.owner_id
                                          AND (($5 <= $7 AND p.location && st_makeenvelope($5, $6, $7, $8, 4326))
                                            OR ($5 > $7 AND (p.location && st_makeenvelope($5, $6, 180, $8, 4326)
                                                         OR p.location && st_makeenvelope(-180, $6, $7, $8, 4326))))
                                        ORDER BY p.memory_id
                                        LIMIT 4097) AS ids) AS c
  WHERE o.owner_id = $1
    AND o.generation = $2
    AND o.revision = $3
    AND o.recovery_epoch = $4
    AND NOT o.tombstoned;

-- Применяется следующая непрерывная редакция. При несовпадении контрольной точки данные не меняются.
-- Получатель сохраняет inbox и все изменения текущей дельты одной транзакцией.
PREPARE apply_projection(uuid,
                         bigint,
                         uuid,
                         bigint,
                         uuid,
                         double precision,
                         double precision) AS
  WITH advanced AS (
           UPDATE app.owner_segments
           SET revision = $4, updated_at = now()
           WHERE owner_id = $1
             AND generation = $2
             AND recovery_epoch = $3
             AND revision = $4 - 1
             AND NOT tombstoned
             AND ($6 IS NULL) = ($7 IS NULL)
           RETURNING owner_id
         ),
       removed AS (
           DELETE FROM app.candidate_points AS p
           USING advanced AS a
           WHERE p.owner_id = a.owner_id AND p.memory_id = $5 AND $6 IS NULL
           RETURNING p.memory_id
         ),
       upserted AS (
           INSERT INTO app.candidate_points (owner_id, memory_id, location, revision)
           SELECT owner_id, $5, st_setsrid(st_makepoint($6, $7), 4326), $4
           FROM advanced
           WHERE $6 IS NOT NULL
           ON CONFLICT (owner_id, memory_id)
              DO UPDATE
                SET location = excluded.location, revision = excluded.revision
           RETURNING memory_id
         )
    SELECT owner_id
    FROM advanced;
