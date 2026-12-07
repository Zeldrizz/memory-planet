CREATE TABLE app.attachment_slots (
 id uuid PRIMARY KEY,
 owner_id uuid NOT NULL REFERENCES app.subjects(id),
 memory_id uuid NOT NULL,
 upload_session_id uuid,
 state text NOT NULL DEFAULT 'RESERVED' CHECK(state IN('RESERVED','AWAITING_UPLOAD','VERIFYING','PROCESSING','READY','FAILED','CANCELLED','PURGING','PURGED')),
 kind text NOT NULL CHECK(kind IN('IMAGE','VIDEO','AUDIO','ATTACHMENT')),
 display_name text NOT NULL CHECK(char_length(display_name)<=255),
 caption text NOT NULL DEFAULT '' CHECK(char_length(caption)<=2000),
 position bigint NOT NULL,
 generation bigint NOT NULL DEFAULT 1 CHECK(generation>0),
 memory_generation bigint NOT NULL CHECK(memory_generation>0),
 owner_generation bigint NOT NULL CHECK(owner_generation>0),
 version bigint NOT NULL DEFAULT 1 CHECK(version>0),
 physical_revision bigint NOT NULL DEFAULT 0 CHECK(physical_revision>=0),
 descriptor jsonb NOT NULL DEFAULT '{}',
 failure_code text,
 created_at timestamptz NOT NULL DEFAULT now(),
 updated_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(owner_id,id),
 FOREIGN KEY(owner_id,memory_id) REFERENCES app.memories(owner_id,id)
);
CREATE INDEX attachments_memory ON app.attachment_slots(memory_id,position,id);
CREATE INDEX attachments_owner ON app.attachment_slots(owner_id,state);

-- Publication invariant is checked at transaction end, so an atomic edit may replace content.
CREATE FUNCTION app.check_published_content() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE mid uuid;
BEGIN
    IF TG_TABLE_NAME='memories' THEN mid=NEW.id;
    ELSIF TG_OP='DELETE' THEN mid=OLD.memory_id;
    ELSE mid=NEW.memory_id; END IF;
    IF EXISTS(SELECT 1 FROM app.memories m WHERE m.id=mid AND m.state='PUBLISHED'
       AND btrim(m.title)='' AND btrim(m.body_markdown)=''
       AND NOT EXISTS(SELECT 1 FROM app.attachment_slots a WHERE a.memory_id=m.id AND a.state='READY')) THEN
        RAISE EXCEPTION 'Published memory requires content' USING ERRCODE='23514';
    END IF;
    RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER published_memory_content AFTER INSERT OR UPDATE ON app.memories DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.check_published_content();
CREATE CONSTRAINT TRIGGER published_media_content AFTER INSERT OR UPDATE OR DELETE ON app.attachment_slots DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.check_published_content();
