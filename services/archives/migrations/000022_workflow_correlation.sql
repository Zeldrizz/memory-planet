ALTER TABLE app.workflows ADD COLUMN correlation_id uuid NOT NULL
 DEFAULT coalesce(nullif(current_setting('app.correlation_id',true),'')::uuid,gen_random_uuid());
