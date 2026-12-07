-- The publishing transaction records which immutable manifest superseded old
-- derivative allocations. It never authorizes removal of the original.
CREATE TABLE app.variant_retirements (
    id uuid PRIMARY KEY,
    asset_id uuid NOT NULL REFERENCES app.physical_assets(id),
    owner_id uuid NOT NULL REFERENCES app.storage_accounts(owner_id),
    generation bigint NOT NULL CHECK(generation>0),
    manifest_id uuid NOT NULL,
    recovery_epoch uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
