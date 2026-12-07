ALTER TABLE app.attachment_slots ADD COLUMN request_hash bytea;
ALTER TABLE app.attachment_slots ADD COLUMN physical_hash bytea;
ALTER TABLE app.attachment_slots ADD COLUMN terminal boolean NOT NULL DEFAULT false;
CREATE UNIQUE INDEX attachments_upload ON app.attachment_slots(upload_session_id);
CREATE TABLE app.attachment_actions (
 id uuid PRIMARY KEY,
 asset_id uuid NOT NULL REFERENCES app.attachment_slots(id),
 owner_id uuid NOT NULL REFERENCES app.subjects(id),
 kind text NOT NULL CHECK(kind IN('DETACH','REPROCESS','CANCEL_UPLOAD','REBIND')),
 fence jsonb NOT NULL,
 manifest_id uuid,
 next_generation bigint,
 receipt jsonb,
 privacy_intent_id uuid REFERENCES app.privacy_intents(id),
 created_at timestamptz NOT NULL DEFAULT now(),
 acknowledged_at timestamptz
);
CREATE INDEX attachment_actions_pending ON app.attachment_actions(created_at,id)
 WHERE acknowledged_at IS NULL;
