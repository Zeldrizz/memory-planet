CREATE TABLE app.jobs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(), owner_id uuid REFERENCES app.subjects(id),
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

CREATE TABLE app.idempotency_records (
    actor_id uuid NOT NULL REFERENCES app.subjects(id), route_scope text NOT NULL, key_hash bytea NOT NULL, request_hash bytea NOT NULL,
    state text NOT NULL DEFAULT 'SUCCEEDED', resource_id uuid, result_status integer NOT NULL,
    safe_result jsonb NOT NULL DEFAULT '{}', created_at timestamptz NOT NULL DEFAULT now(), expires_at timestamptz NOT NULL DEFAULT now()+interval '24 hours',
    PRIMARY KEY(actor_id,route_scope,key_hash)
);
CREATE TABLE app.audit_events (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(), owner_id uuid NOT NULL REFERENCES app.subjects(id), actor_id uuid REFERENCES app.subjects(id),
    action text NOT NULL, entity_type text NOT NULL, entity_id uuid NOT NULL, entity_version bigint,
    safe_details jsonb NOT NULL DEFAULT '{}', created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX audit_owner ON app.audit_events(owner_id,created_at DESC,id DESC);
CREATE TABLE app.privacy_intents (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(), owner_id uuid NOT NULL REFERENCES app.subjects(id),
    action text NOT NULL, targets jsonb NOT NULL, payload_digest text NOT NULL,
    state text NOT NULL DEFAULT 'PENDING' CHECK(state IN ('PENDING','DURABLE')),
    journal_reference text, created_at timestamptz NOT NULL DEFAULT now(), acknowledged_at timestamptz
);
CREATE INDEX privacy_pending ON app.privacy_intents(created_at) WHERE state='PENDING';

ALTER TABLE app.audit_events ADD COLUMN correlation_id uuid NOT NULL
 DEFAULT coalesce(nullif(current_setting('app.correlation_id',true),'')::uuid,gen_random_uuid());
ALTER TABLE app.privacy_intents ADD COLUMN envelope bytea;
ALTER TABLE app.privacy_intents ADD COLUMN envelope_hash text;
ALTER TABLE app.privacy_intents ADD CONSTRAINT privacy_envelope_pair CHECK((envelope IS NULL)=(envelope_hash IS NULL));
