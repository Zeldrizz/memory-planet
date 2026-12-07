ALTER TABLE app.account_administrators RENAME COLUMN created_at TO granted_at;
ALTER TABLE app.account_administrators ADD COLUMN principal text NOT NULL DEFAULT 'migration';
CREATE TABLE app.idempotency_records (
    actor_id uuid NOT NULL REFERENCES app.users(id), route_scope text NOT NULL, key_hash bytea NOT NULL, request_hash bytea NOT NULL,
    state text NOT NULL DEFAULT 'SUCCEEDED', resource_id uuid, result_status integer NOT NULL,
    safe_result jsonb NOT NULL DEFAULT '{}', created_at timestamptz NOT NULL DEFAULT now(), expires_at timestamptz NOT NULL DEFAULT now()+interval '24 hours',
    PRIMARY KEY(actor_id,route_scope,key_hash)
);
CREATE TABLE app.audit_events (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(), owner_id uuid NOT NULL REFERENCES app.users(id), actor_id uuid REFERENCES app.users(id),
    action text NOT NULL, entity_type text NOT NULL, entity_id uuid NOT NULL, entity_version bigint,
    safe_details jsonb NOT NULL DEFAULT '{}', created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX audit_owner ON app.audit_events(owner_id,created_at DESC,id DESC);
CREATE TABLE app.privacy_intents (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(), owner_id uuid NOT NULL REFERENCES app.users(id),
    action text NOT NULL, targets jsonb NOT NULL, payload_digest text NOT NULL,
    state text NOT NULL DEFAULT 'PENDING' CHECK(state IN ('PENDING','DURABLE')),
    journal_reference text, created_at timestamptz NOT NULL DEFAULT now(), acknowledged_at timestamptz
);
CREATE INDEX privacy_pending ON app.privacy_intents(created_at) WHERE state='PENDING';

ALTER TABLE app.audit_events ADD COLUMN correlation_id uuid NOT NULL
 DEFAULT coalesce(nullif(current_setting('app.correlation_id',true),'')::uuid,gen_random_uuid());

CREATE TABLE app.account_admin_audit (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    actor_id uuid NOT NULL REFERENCES app.users(id), target_id uuid REFERENCES app.users(id),
    action text NOT NULL CHECK(action IN('account.block','account.unblock','account.revoke_sessions','quota.override','quota.inherit','quota.default','quota.all')),
    reason text NOT NULL CHECK(length(reason) BETWEEN 1 AND 200),
    previous_limit_bytes bigint, limit_bytes bigint,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX account_admin_audit_created_idx ON app.account_admin_audit(id DESC);

CREATE TABLE app.admin_commands (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
 actor_id uuid NOT NULL REFERENCES app.users(id),
 session_id uuid NOT NULL,
 route_scope text NOT NULL,
 key_hash bytea NOT NULL CHECK(octet_length(key_hash)=32),
 request_hash bytea NOT NULL CHECK(octet_length(request_hash)=32),
 binding_hash bytea NOT NULL CHECK(octet_length(binding_hash)=32),
 action text NOT NULL CHECK(action IN('quota.default','quota.override','account.block','account.revoke_sessions')),
 target_id uuid REFERENCES app.users(id),
 expected_version bigint NOT NULL CHECK(expected_version>0),
 parameters jsonb NOT NULL,
 state text NOT NULL DEFAULT 'ACCEPTED' CHECK(state IN('ACCEPTED','SUCCEEDED','FAILED')),
 result jsonb,
 receipt_hash bytea,
 created_at timestamptz NOT NULL DEFAULT now(),
 completed_at timestamptz
);
