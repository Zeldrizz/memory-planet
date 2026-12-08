-- Trusted extension; installed by the migration role, never by the runtime.
CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public;

ALTER TABLE app.users ADD COLUMN owner_bucket integer
    GENERATED ALWAYS AS(runtime.owner_bucket(id)) STORED;
ALTER TABLE app.users ADD COLUMN admin_search text GENERATED ALWAYS AS(
    lower(coalesce(email_normalized,'') || ' ' || coalesce(handle,'') || ' ' || display_name)
) STORED;
CREATE INDEX users_admin_search ON app.users USING gin(admin_search public.gin_trgm_ops);
CREATE INDEX users_admin_bucket_id ON app.users(owner_bucket,id);

-- UUID survives relocation even when two primaries have the same local ID.
-- The old identity column remains nonunique for existing internal consumers.
ALTER TABLE app.account_admin_audit ADD COLUMN entry_id uuid NOT NULL DEFAULT gen_random_uuid();
ALTER TABLE app.account_admin_audit DROP CONSTRAINT account_admin_audit_pkey;
ALTER TABLE app.account_admin_audit ADD PRIMARY KEY(entry_id);

ALTER TABLE app.account_admin_audit ADD COLUMN owner_bucket integer
    GENERATED ALWAYS AS(runtime.owner_bucket(actor_id)) STORED;
CREATE INDEX account_admin_audit_seek ON app.account_admin_audit(created_at DESC,entry_id DESC);
CREATE INDEX account_admin_audit_bucket_seek ON app.account_admin_audit(owner_bucket,created_at DESC,entry_id DESC);

-- Keyset fields are immutable even if a future runtime path attempts an update.
CREATE FUNCTION app.guard_admin_audit_entry() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'immutable administrative audit entry' USING ERRCODE = '23514';
END;
$$;
REVOKE ALL ON FUNCTION app.guard_admin_audit_entry() FROM PUBLIC;
CREATE TRIGGER account_admin_audit_immutable BEFORE UPDATE ON app.account_admin_audit
    FOR EACH ROW EXECUTE FUNCTION app.guard_admin_audit_entry();
