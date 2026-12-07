ALTER TABLE app.restore_storage ADD COLUMN write_cut jsonb;
ALTER TABLE app.restore_storage ADD COLUMN write_quiescence jsonb;
ALTER TABLE app.restore_object_attempts ADD COLUMN delete_token uuid UNIQUE;
ALTER TABLE app.restore_object_attempts ADD COLUMN cleaned_at timestamptz;
ALTER TABLE app.restore_object_attempts ADD CONSTRAINT abandoned_cleanup_valid
 CHECK (cleaned_at IS NULL OR (abandoned_at IS NOT NULL AND delete_token IS NOT NULL));
