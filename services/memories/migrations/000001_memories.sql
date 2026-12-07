CREATE SCHEMA IF NOT EXISTS app;
-- These are bounded public profile projections and durable owner fences.
-- No email, credential, session or authentication authority is stored here.
CREATE TABLE app.subjects (
 id uuid PRIMARY KEY,
 handle text,
 display_name text NOT NULL DEFAULT 'Deleted account',
 avatar text NOT NULL DEFAULT 'planet-sage',
 state text NOT NULL CHECK(state IN('PENDING_VERIFICATION','ACTIVE','DELETING','DELETED')),
 generation bigint NOT NULL CHECK(generation>0),
 version bigint NOT NULL CHECK(version>0),
 provisioned boolean NOT NULL DEFAULT false,
 updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX subjects_handle ON app.subjects(handle);
CREATE TABLE app.owner_revisions (
 owner_id uuid PRIMARY KEY REFERENCES app.subjects(id),
 spatial_revision bigint NOT NULL DEFAULT 1 CHECK(spatial_revision>0)
);
CREATE TABLE app.friendships (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_low_id uuid NOT NULL REFERENCES app.subjects(id),
    user_high_id uuid NOT NULL REFERENCES app.subjects(id),
    requested_by uuid NOT NULL REFERENCES app.subjects(id),
    state text NOT NULL CHECK (state IN ('PENDING','ACCEPTED')),
    created_at timestamptz NOT NULL DEFAULT now(),
    accepted_at timestamptz,
    version bigint NOT NULL DEFAULT 1,
    UNIQUE(user_low_id,user_high_id),
    CHECK (user_low_id<user_high_id),
    CHECK (requested_by IN (user_low_id,user_high_id)),
    CHECK ((state='ACCEPTED')=(accepted_at IS NOT NULL))
);
CREATE INDEX friendships_high ON app.friendships(user_high_id,state);
CREATE TABLE app.user_blocks (
    blocker_id uuid NOT NULL REFERENCES app.subjects(id),
    blocked_id uuid NOT NULL REFERENCES app.subjects(id),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(blocker_id,blocked_id),
    CHECK(blocker_id<>blocked_id)
);
CREATE INDEX blocks_reverse ON app.user_blocks(blocked_id,blocker_id);
CREATE TABLE app.audience_groups (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_id uuid NOT NULL REFERENCES app.subjects(id),
    name text NOT NULL CHECK(char_length(name) BETWEEN 1 AND 100),
    normalized_name text NOT NULL,
    description text NOT NULL DEFAULT '' CHECK(char_length(description)<=2000),
    version bigint NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE(owner_id,id), UNIQUE(owner_id,normalized_name)
);
CREATE TABLE app.audience_group_members (
    owner_id uuid NOT NULL REFERENCES app.subjects(id),
    group_id uuid NOT NULL,
    member_user_id uuid NOT NULL REFERENCES app.subjects(id),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(group_id,member_user_id),
    FOREIGN KEY(owner_id,group_id) REFERENCES app.audience_groups(owner_id,id) ON DELETE CASCADE,
    CHECK(owner_id<>member_user_id)
);
CREATE INDEX members_viewer ON app.audience_group_members(member_user_id,owner_id,group_id);
CREATE TABLE app.access_categories (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_id uuid NOT NULL REFERENCES app.subjects(id),
    name text NOT NULL CHECK(char_length(name) BETWEEN 1 AND 100),
    normalized_name text NOT NULL,
    description text NOT NULL DEFAULT '' CHECK(char_length(description)<=2000),
    is_private_system boolean NOT NULL DEFAULT false,
    version bigint NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE(owner_id,id), UNIQUE(owner_id,normalized_name)
);
CREATE UNIQUE INDEX category_private ON app.access_categories(owner_id) WHERE is_private_system;
CREATE TABLE app.category_group_grants (
    owner_id uuid NOT NULL REFERENCES app.subjects(id),
    category_id uuid NOT NULL,
    group_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(category_id,group_id),
    FOREIGN KEY(owner_id,category_id) REFERENCES app.access_categories(owner_id,id) ON DELETE CASCADE,
    FOREIGN KEY(owner_id,group_id) REFERENCES app.audience_groups(owner_id,id) ON DELETE CASCADE
);
CREATE FUNCTION app.guard_private_category() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_TABLE_NAME='category_group_grants' THEN
        IF EXISTS(SELECT 1 FROM app.access_categories WHERE id=NEW.category_id AND is_private_system) THEN
            RAISE EXCEPTION 'Private category cannot grant access' USING ERRCODE='23514';
        END IF;
        RETURN NEW;
    END IF;
    IF OLD.is_private_system AND (TG_OP='DELETE' OR NEW.is_private_system IS DISTINCT FROM true OR NEW.owner_id IS DISTINCT FROM OLD.owner_id) THEN
        RAISE EXCEPTION 'Private category is permanent' USING ERRCODE='23514';
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER private_category_guard BEFORE UPDATE OR DELETE ON app.access_categories FOR EACH ROW EXECUTE FUNCTION app.guard_private_category();
CREATE TRIGGER private_grant_guard BEFORE INSERT OR UPDATE ON app.category_group_grants FOR EACH ROW EXECUTE FUNCTION app.guard_private_category();

CREATE TABLE app.memories (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_id uuid NOT NULL REFERENCES app.subjects(id),
    access_category_id uuid NOT NULL,
    state text NOT NULL DEFAULT 'DRAFT' CHECK(state IN ('DRAFT','PUBLISHED','TRASHED','PURGING','PURGED')),
    state_before_trash text CHECK(state_before_trash IN ('DRAFT','PUBLISHED')),
    title text NOT NULL DEFAULT '' CHECK(char_length(title)<=200),
    body_markdown text NOT NULL DEFAULT '' CHECK(char_length(body_markdown)<=100000),
    approved_location geometry(Point,4326),
    location_source text CHECK(location_source IN ('MANUAL','EXIF_ACCEPTED','SEARCH_ACCEPTED','DEVICE_ACCEPTED')),
    location_accuracy_m integer CHECK(location_accuracy_m>=0),
    place_label text CHECK(char_length(place_label)<=500),
    place_provider text,
    place_provider_reference text,
    capture_local timestamp,
    capture_utc timestamptz,
    capture_timezone text,
    capture_timezone_status text NOT NULL DEFAULT 'NOT_SET' CHECK(capture_timezone_status IN ('KNOWN_ZONE','KNOWN_OFFSET','UNKNOWN','NOT_SET')),
    capture_offset_minutes smallint CHECK(capture_offset_minutes BETWEEN -840 AND 840),
    capture_precision text NOT NULL DEFAULT 'UNKNOWN' CHECK(capture_precision IN ('INSTANT','DAY','MONTH','YEAR','UNKNOWN')),
    capture_source text CHECK(capture_source IN ('MANUAL','EXIF_ACCEPTED','IMPORT')),
    version bigint NOT NULL DEFAULT 1,
    lifecycle_generation bigint NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
    trashed_at timestamptz, purge_after timestamptz, purged_at timestamptz,
    search_document tsvector GENERATED ALWAYS AS (to_tsvector('simple',coalesce(title,'')||' '||coalesce(body_markdown,''))) STORED,
    UNIQUE(owner_id,id),
    FOREIGN KEY(owner_id,access_category_id) REFERENCES app.access_categories(owner_id,id),
    CHECK(approved_location IS NULL OR (ST_X(approved_location) BETWEEN -180 AND 180 AND ST_Y(approved_location) BETWEEN -90 AND 90)),
    CHECK((approved_location IS NULL)=(location_source IS NULL)),
    CHECK(state<>'PUBLISHED' OR approved_location IS NOT NULL),
    CHECK(capture_timezone_status NOT IN ('UNKNOWN','NOT_SET') OR capture_utc IS NULL),
    CHECK(capture_timezone_status<>'KNOWN_ZONE' OR capture_timezone IS NOT NULL),
    CHECK(capture_timezone_status<>'KNOWN_OFFSET' OR capture_offset_minutes IS NOT NULL)
);
CREATE INDEX memories_geo ON app.memories USING gist(approved_location) WHERE state='PUBLISHED';
CREATE INDEX memories_owner ON app.memories(owner_id,state,created_at DESC,id DESC);
CREATE INDEX memories_category ON app.memories(access_category_id,state);
CREATE INDEX memories_purge ON app.memories(state,purge_after);
CREATE INDEX memories_capture ON app.memories(owner_id,capture_utc,id);
CREATE INDEX memories_search ON app.memories USING gin(search_document);
CREATE TABLE app.tags (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(), owner_id uuid NOT NULL REFERENCES app.subjects(id),
    name text NOT NULL CHECK(char_length(name) BETWEEN 1 AND 100), normalized_name text NOT NULL,
    version bigint NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE(owner_id,id), UNIQUE(owner_id,normalized_name)
);
CREATE TABLE app.memory_tags (
    owner_id uuid NOT NULL, memory_id uuid NOT NULL, tag_id uuid NOT NULL,
    PRIMARY KEY(memory_id,tag_id),
    FOREIGN KEY(owner_id,memory_id) REFERENCES app.memories(owner_id,id) ON DELETE CASCADE,
    FOREIGN KEY(owner_id,tag_id) REFERENCES app.tags(owner_id,id) ON DELETE CASCADE
);
CREATE INDEX memory_tags_tag ON app.memory_tags(tag_id,memory_id);
CREATE TABLE app.collections (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(), owner_id uuid NOT NULL REFERENCES app.subjects(id),
    title text NOT NULL CHECK(char_length(title) BETWEEN 1 AND 200), description text NOT NULL DEFAULT '' CHECK(char_length(description)<=2000),
    version bigint NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(), UNIQUE(owner_id,id)
);
CREATE TABLE app.collection_memories (
    owner_id uuid NOT NULL, collection_id uuid NOT NULL, memory_id uuid NOT NULL, position bigint NOT NULL,
    PRIMARY KEY(collection_id,memory_id),
    FOREIGN KEY(owner_id,collection_id) REFERENCES app.collections(owner_id,id) ON DELETE CASCADE,
    FOREIGN KEY(owner_id,memory_id) REFERENCES app.memories(owner_id,id) ON DELETE CASCADE
);
CREATE INDEX collection_order ON app.collection_memories(collection_id,position,memory_id);
