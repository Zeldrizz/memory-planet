CREATE SCHEMA IF NOT EXISTS app;
CREATE TABLE app.users (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    email_normalized text UNIQUE,
    handle text UNIQUE,
    display_name text NOT NULL CHECK (char_length(display_name) BETWEEN 1 AND 100),
    locale text NOT NULL DEFAULT 'ru' CHECK (locale IN ('ru','en')),
    display_timezone text NOT NULL DEFAULT 'UTC',
    state text NOT NULL DEFAULT 'PENDING_VERIFICATION' CHECK (state IN ('PENDING_VERIFICATION','ACTIVE','DELETING','DELETED')),
    email_verified_at timestamptz,
    auth_version bigint NOT NULL DEFAULT 1 CHECK (auth_version > 0),
    version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    CHECK (state = 'DELETED' OR (email_normalized IS NOT NULL AND handle ~ '^[a-z0-9_]{3,32}$'))
);
CREATE TABLE app.user_credentials (
    user_id uuid PRIMARY KEY REFERENCES app.users(id),
    password_hash text NOT NULL,
    password_changed_at timestamptz NOT NULL DEFAULT now(),
    version bigint NOT NULL DEFAULT 1
);
CREATE TABLE app.sessions (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id uuid NOT NULL REFERENCES app.users(id),
    token_hash bytea NOT NULL UNIQUE CHECK (octet_length(token_hash)=32),
    csrf_key_id text NOT NULL,
    auth_version bigint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    last_seen_at timestamptz NOT NULL DEFAULT now(),
    idle_expires_at timestamptz NOT NULL,
    absolute_expires_at timestamptz NOT NULL,
    revoked_at timestamptz
);
CREATE INDEX sessions_user ON app.sessions(user_id,revoked_at);
CREATE INDEX sessions_expiry ON app.sessions(absolute_expires_at);
CREATE TABLE app.email_tokens (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id uuid NOT NULL REFERENCES app.users(id),
    purpose text NOT NULL CHECK (purpose IN ('VERIFY_EMAIL','RESET_PASSWORD')),
    token_hash bytea NOT NULL UNIQUE CHECK (octet_length(token_hash)=32),
    email_snapshot text NOT NULL,
    auth_version_at_issue bigint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    consumed_at timestamptz,
    invalidated_at timestamptz
);
CREATE INDEX email_tokens_user ON app.email_tokens(user_id,purpose);
CREATE TABLE app.rate_limits (
    key_hash bytea NOT NULL,
    window_start timestamptz NOT NULL,
    hits integer NOT NULL CHECK (hits>0),
    PRIMARY KEY(key_hash,window_start)
);


ALTER TABLE app.users ADD COLUMN avatar text NOT NULL DEFAULT 'planet-sage'
 CHECK(avatar ~ '^(planet|star|moon|comet)-(sage|lavender|sand|ocean)$');
ALTER TABLE app.users ADD COLUMN map_preferences jsonb NOT NULL DEFAULT '{"simplified":false,"labels":"local","remember_view":true}'
 CHECK(jsonb_typeof(map_preferences)='object' AND map_preferences ?& ARRAY['simplified','labels','remember_view']
 AND jsonb_typeof(map_preferences->'simplified')='boolean' AND jsonb_typeof(map_preferences->'remember_view')='boolean'
 AND map_preferences->>'labels' IN('local','ru','en'));

ALTER TABLE app.users ADD COLUMN blocked_at timestamptz;
ALTER TABLE app.users ADD COLUMN provisioned_at timestamptz;
ALTER TABLE app.users ADD COLUMN generation bigint NOT NULL DEFAULT 1 CHECK(generation>0);
CREATE TABLE app.account_administrators (
    user_id uuid PRIMARY KEY REFERENCES app.users(id),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE app.account_provisioning (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_id uuid NOT NULL UNIQUE REFERENCES app.users(id),
    generation bigint NOT NULL DEFAULT 1 CHECK(generation>0),
    memories_done boolean NOT NULL DEFAULT false,
    media_done boolean NOT NULL DEFAULT false,
    state text NOT NULL DEFAULT 'PENDING' CHECK(state IN('PENDING','SUCCEEDED','CANCELLED')),
    attempts integer NOT NULL DEFAULT 0 CHECK(attempts>=0),
    available_at timestamptz NOT NULL DEFAULT now(),
    lease_token uuid,
    lease_until timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    CHECK((lease_token IS NULL)=(lease_until IS NULL))
);
CREATE INDEX account_provisioning_pending ON app.account_provisioning(available_at,id) WHERE state='PENDING';
CREATE TABLE app.jobs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(), owner_id uuid REFERENCES app.users(id),
    kind text NOT NULL, aggregate_type text NOT NULL, aggregate_id uuid NOT NULL,
    aggregate_generation bigint NOT NULL DEFAULT 1, dedupe_key text NOT NULL UNIQUE,
    payload_version integer NOT NULL DEFAULT 1, payload jsonb NOT NULL DEFAULT '{}',
    sensitive_payload_encrypted bytea, sensitive_payload_key_id text,
    state text NOT NULL DEFAULT 'PENDING' CHECK(state IN ('PENDING','RUNNING','RETRY_WAIT','SUCCEEDED','FAILED','CANCELLED')),
    attempt_count integer NOT NULL DEFAULT 0 CHECK(attempt_count>=0), max_attempts integer NOT NULL DEFAULT 5 CHECK(max_attempts>0),
    available_at timestamptz NOT NULL DEFAULT now(), lease_token uuid, lease_until timestamptz, heartbeat_at timestamptz,
    last_error_code text, created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX jobs_ready ON app.jobs(kind,available_at,id) WHERE state IN ('PENDING','RETRY_WAIT');
CREATE INDEX jobs_lease ON app.jobs(lease_until) WHERE state='RUNNING';
CREATE INDEX jobs_aggregate ON app.jobs(aggregate_type,aggregate_id);
CREATE TABLE app.job_attempts (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(), job_id uuid NOT NULL REFERENCES app.jobs(id), attempt_no integer NOT NULL,
    lease_token uuid NOT NULL, worker_role text NOT NULL, started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz, outcome text, error_code text, UNIQUE(job_id,attempt_no)
);
ALTER TABLE app.jobs ADD COLUMN correlation_id uuid NOT NULL
 DEFAULT coalesce(nullif(current_setting('app.correlation_id',true),'')::uuid,gen_random_uuid());

CREATE TABLE app.runtime_control (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 restore_required boolean NOT NULL DEFAULT false,
 journal_digest text,
 journal_count bigint NOT NULL DEFAULT 0,
 verified_at timestamptz,
 updated_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO app.runtime_control(singleton) VALUES(true);
CREATE TABLE app.privacy_replays (
 event_id uuid PRIMARY KEY,
 envelope_digest text NOT NULL,
 applied_at timestamptz NOT NULL DEFAULT now()
);
