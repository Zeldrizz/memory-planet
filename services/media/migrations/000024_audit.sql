-- Physical-owner history can be imported without a foreign database join.
-- Logical attachment commands continue to audit in Memories.
CREATE TABLE app.audit_events (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
 owner_id uuid NOT NULL REFERENCES app.storage_accounts(owner_id),
 actor_id uuid REFERENCES app.storage_accounts(owner_id),
 action text NOT NULL,
 entity_type text NOT NULL,
 entity_id uuid NOT NULL,
 entity_version bigint,
 safe_details jsonb NOT NULL DEFAULT '{}',
 created_at timestamptz NOT NULL DEFAULT now(),
 correlation_id uuid NOT NULL DEFAULT coalesce(nullif(current_setting('app.correlation_id',true),'')::uuid,gen_random_uuid())
);
CREATE INDEX audit_owner ON app.audit_events(owner_id,created_at DESC,id DESC);
