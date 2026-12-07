package postgres

const exportLibraryJSON = `
jsonb_build_object(
    'categories', coalesce(
        (
            SELECT jsonb_agg(
                    jsonb_build_object('key', id, 'name', name, 'description', description)
                    ORDER BY id
                )
            FROM app.access_categories
            WHERE owner_id = $1
        ),
        '[]'
    ),
    'tags', coalesce(
        (
            SELECT jsonb_agg(
                    jsonb_build_object('key', id, 'name', name)
                    ORDER BY id
                )
            FROM app.tags
            WHERE owner_id = $1
        ),
        '[]'
    ),
    'collections', coalesce(
        (
            SELECT jsonb_agg(
                    jsonb_build_object('key', id, 'name', title, 'description', description)
                    ORDER BY id
                )
            FROM app.collections
            WHERE owner_id = $1
        ),
        '[]'
    )
)
`

const exportMemoryJSON = `
jsonb_build_object(
    'key', m.id,
    'source_version', m.version,
    'source_state', m.state,
    'title', m.title,
    'body_markdown', m.body_markdown,
    'category_key', m.access_category_id,
    'location', CASE
        WHEN m.approved_location IS NULL THEN NULL
        ELSE jsonb_build_object(
            'lon', ST_X (m.approved_location),
            'lat', ST_Y (m.approved_location),
            'source', m.location_source,
            'accuracy_m', m.location_accuracy_m,
            'place_label', m.place_label
        )
    END,
    'capture_time', CASE
        WHEN m.capture_local IS NULL THEN NULL
        ELSE jsonb_build_object(
            'local', to_char(m.capture_local, 'YYYY-MM-DD"T"HH24:MI:SS'),
            'utc', to_char(m.capture_utc AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
            'timezone', m.capture_timezone,
            'timezone_status', m.capture_timezone_status,
            'offset_minutes', m.capture_offset_minutes,
            'precision', m.capture_precision,
            'source', m.capture_source
        )
    END,
    'tag_keys', coalesce(
        (
            SELECT jsonb_agg(
                    tag_id
                    ORDER BY tag_id
                )
            FROM app.memory_tags
            WHERE memory_id = m.id
        ),
        '[]'
    ),
    'collection_keys', coalesce(
        (
            SELECT jsonb_agg(
                    collection_id
                    ORDER BY collection_id
                )
            FROM app.collection_memories cm
                JOIN app.collections c ON c.id=cm.collection_id AND c.owner_id=m.owner_id
            WHERE memory_id = m.id
        ),
        '[]'
    ),
    'files', '[]'::jsonb, 'skipped_files', '[]'::jsonb
)
`

const exportSlotsJSON = `
coalesce((
 SELECT jsonb_agg(jsonb_build_object(
  'fence',jsonb_build_object(
   'asset_id',a.id,'upload_id',a.upload_session_id,'memory_id',m.id,'owner_id',m.owner_id,
   'asset_generation',a.generation,'memory_generation',a.memory_generation,
   'owner_generation',a.owner_generation,'recovery_epoch',$3::text),
  'version',a.version,'state',a.state,'kind',a.kind,
  'display_name',a.display_name,'caption',a.caption,'descriptor',a.descriptor
 ) ORDER BY a.position,a.id)
 FROM app.attachment_slots a WHERE a.owner_id=m.owner_id AND a.memory_id=m.id
 AND NOT a.terminal AND a.state NOT IN('RESERVED','PURGING','PURGED','CANCELLED')
 AND a.memory_generation=m.lifecycle_generation
),'[]'::jsonb)
`
