-- Operator-only rebuild receipts. Runtime may consume the resulting projection,
-- but cannot mark a restore complete or manufacture source acknowledgments.
CREATE TABLE app.restore_projection (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 restore_id uuid NOT NULL UNIQUE,
 stamp jsonb NOT NULL,
 next_cursor jsonb NOT NULL,
 complete boolean NOT NULL DEFAULT false,
 proof jsonb,
 verified_at timestamptz
);
CREATE TABLE app.restore_projection_owners (
 owner_id uuid PRIMARY KEY REFERENCES app.owner_segments(owner_id),
 record jsonb NOT NULL
);
CREATE TABLE app.restore_projection_pages (
 after_key text PRIMARY KEY,
 digest text NOT NULL CHECK(digest ~ '^[a-f0-9]{64}$')
);
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_projection,
 app.restore_projection_owners,app.restore_projection_pages FROM mp_discovery_runtime;
