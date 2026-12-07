CREATE TABLE app.upload_sagas (
 id uuid PRIMARY KEY,
 owner_id uuid NOT NULL REFERENCES app.subjects(id),
 asset_id uuid NOT NULL UNIQUE REFERENCES app.attachment_slots(id),
 preparation jsonb NOT NULL,
 state text NOT NULL DEFAULT 'PENDING' CHECK(state IN('PENDING','BOUND','REJECTED','CANCELLED')),
 error_code text,
 created_at timestamptz NOT NULL DEFAULT now(),
 completed_at timestamptz
);
CREATE INDEX upload_sagas_pending ON app.upload_sagas(created_at,id) WHERE state='PENDING';
