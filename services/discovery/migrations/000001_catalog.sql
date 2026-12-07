CREATE SCHEMA geodata;
CREATE TABLE geodata.cities (
 id bigint PRIMARY KEY CHECK(id>0), name text NOT NULL, ascii_name text NOT NULL,
 country text NOT NULL CHECK(country ~ '^[A-Z]{2}$'),
 longitude double precision NOT NULL CHECK(longitude BETWEEN -180 AND 180),
 latitude double precision NOT NULL CHECK(latitude BETWEEN -90 AND 90),
 population bigint NOT NULL CHECK(population>=0), modified_on date NOT NULL
);
CREATE TABLE geodata.city_names (
 city_id bigint NOT NULL REFERENCES geodata.cities(id) ON DELETE CASCADE,
 normalized text COLLATE "C" NOT NULL, display_name text NOT NULL,
 PRIMARY KEY(normalized,city_id)
);
CREATE INDEX city_names_city ON geodata.city_names(city_id);
CREATE TABLE geodata.catalog_version (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 source_url text NOT NULL, sha256 text NOT NULL CHECK(sha256 ~ '^[a-f0-9]{64}$'),
 imported_at timestamptz NOT NULL DEFAULT now(), city_count bigint NOT NULL,
 license text NOT NULL DEFAULT 'CC BY 4.0'
);

GRANT USAGE ON SCHEMA geodata TO mp_discovery_runtime;
GRANT SELECT ON ALL TABLES IN SCHEMA geodata TO mp_discovery_runtime;
