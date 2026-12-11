CREATE TABLE app.jobs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(), owner_id uuid REFERENCES app.storage_accounts(owner_id),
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
