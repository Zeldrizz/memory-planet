CREATE TABLE app.economy_requests (
    id uuid PRIMARY KEY,
    owner_id uuid NOT NULL REFERENCES app.storage_accounts(owner_id),
    asset_id uuid NOT NULL REFERENCES app.physical_assets(id),
    admission jsonb NOT NULL,
    admission_hash bytea NOT NULL CHECK (octet_length(admission_hash)=32),
    variant_id uuid NOT NULL REFERENCES app.physical_variants(id),
    original_blob_id uuid NOT NULL REFERENCES app.blob_objects(id),
    manifest_id uuid NOT NULL,
    generation bigint NOT NULL CHECK (generation>0),
    memory_generation bigint NOT NULL CHECK (memory_generation>0),
    owner_generation bigint NOT NULL CHECK (owner_generation>0),
    recovery_epoch uuid NOT NULL,
    state text NOT NULL DEFAULT 'PENDING' CHECK (state IN ('PENDING','APPLYING','APPLIED','CANCELLED','FAILED')),
    apply_after timestamptz NOT NULL DEFAULT now()+interval '24 hours',
    privacy_intent_id uuid REFERENCES app.privacy_intents(id),
    error_code text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX economy_active_asset ON app.economy_requests(asset_id) WHERE state IN ('PENDING','APPLYING');
CREATE INDEX economy_owner ON app.economy_requests(owner_id,created_at DESC);
ALTER TABLE app.physical_assets ADD COLUMN economy_variant_id uuid REFERENCES app.physical_variants(id);
