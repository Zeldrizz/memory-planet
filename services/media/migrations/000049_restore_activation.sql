CREATE TABLE runtime.restore_activation (
 restore_id uuid PRIMARY KEY,
 plan_sha256 text NOT NULL CHECK (length(plan_sha256)=64),
 database_id uuid NOT NULL,
 prepared jsonb NOT NULL,
 release_receipts jsonb,
 enable_receipts jsonb,
 stage text NOT NULL CHECK(stage IN ('PREPARED','RELEASED','ENABLED')),
 prepared_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 released_at timestamptz,
 enabled_at timestamptz
);
REVOKE ALL ON runtime.restore_activation FROM PUBLIC;
DO $body$
BEGIN
 EXECUTE format('REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON runtime.restore_activation FROM %I',
 regexp_replace(current_user,'_owner$','_runtime'));
END
$body$;
