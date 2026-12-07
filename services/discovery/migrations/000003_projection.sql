CREATE TABLE app.owner_segments (
 owner_id uuid PRIMARY KEY,
 generation bigint NOT NULL CHECK(generation>0),
 desired_revision bigint NOT NULL CHECK(desired_revision>0),
 revision bigint NOT NULL DEFAULT 0 CHECK(revision>=0),
 tombstoned boolean NOT NULL DEFAULT false,
 current_build uuid,
 dirty boolean NOT NULL DEFAULT true,
 build_id uuid,
 build_revision bigint NOT NULL DEFAULT 0,
 build_after uuid,
 lease_id uuid,
 lease_until timestamptz,
 retry_after timestamptz NOT NULL DEFAULT now(),
 CHECK((lease_id IS NULL)=(lease_until IS NULL)),
 CHECK(current_build IS NULL OR revision>0)
);
CREATE INDEX owner_segments_pending ON app.owner_segments(retry_after,owner_id) WHERE dirty AND NOT tombstoned;
CREATE TABLE app.candidate_points (
 owner_id uuid NOT NULL REFERENCES app.owner_segments(owner_id),
 build_id uuid NOT NULL,
 memory_id uuid NOT NULL,
 location geometry(Point,4326) NOT NULL,
 PRIMARY KEY(owner_id,build_id,memory_id),
 CHECK(ST_X(location) BETWEEN -180 AND 180 AND ST_Y(location) BETWEEN -90 AND 90)
);
CREATE INDEX candidate_points_geo ON app.candidate_points USING gist(location);
CREATE TABLE app.inventory_cursor (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 after_owner uuid,
 next_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO app.inventory_cursor(singleton) VALUES(true);
CREATE TABLE app.account_deletions (
 owner_id uuid PRIMARY KEY REFERENCES app.owner_segments(owner_id),
 workflow_id uuid NOT NULL UNIQUE,
 generation bigint NOT NULL,
 recovery_epoch uuid NOT NULL
);
