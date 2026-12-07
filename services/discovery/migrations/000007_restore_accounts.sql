-- Technical exchange receipts; lifecycle ownership remains inside this service.
CREATE TABLE app.restore_account_fences (
 owner_id uuid PRIMARY KEY,
 stamp jsonb NOT NULL,
 record jsonb NOT NULL
);
CREATE TABLE app.restore_account_proof (
 restore_id uuid PRIMARY KEY,
 proof jsonb NOT NULL,
 verified_at timestamptz NOT NULL DEFAULT now()
);
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON app.restore_account_fences,
 app.restore_account_proof FROM mp_discovery_runtime;
