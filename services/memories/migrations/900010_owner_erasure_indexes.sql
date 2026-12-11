-- Bounded erasure batches must not rescan all already-cleaned content.
CREATE INDEX memories_owner_erasure ON app.memories(owner_id,id) WHERE (
 state<>'PURGED' OR state_before_trash IS NOT NULL OR title<>'' OR body_markdown<>''
 OR approved_location IS NOT NULL OR location_source IS NOT NULL OR location_accuracy_m IS NOT NULL
 OR place_label IS NOT NULL OR place_provider IS NOT NULL OR place_provider_reference IS NOT NULL
 OR capture_local IS NOT NULL OR capture_utc IS NOT NULL OR capture_timezone IS NOT NULL
 OR capture_offset_minutes IS NOT NULL OR capture_timezone_status<>'NOT_SET'
 OR capture_precision<>'UNKNOWN' OR capture_source IS NOT NULL
);

CREATE INDEX attachment_slots_owner_erasure ON app.attachment_slots(owner_id,id)
    WHERE NOT terminal OR caption<>'' OR display_name<>'' OR descriptor<>'{}'::jsonb;

CREATE INDEX upload_sagas_owner_erasure ON app.upload_sagas(owner_id,id)
    WHERE preparation ? 'input';

CREATE INDEX export_snapshots_owner_erasure ON app.export_snapshots(owner_id,id)
    WHERE state<>'CLOSED' OR library IS NOT NULL;
