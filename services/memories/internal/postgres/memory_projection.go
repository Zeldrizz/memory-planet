package postgres

// memoryJSON is the shared response projection for single reads, locked reads,
// and paginated lists. $1 is always the viewer; callers apply the appropriate
// visibility/ownership predicate before returning this projection.
const memoryJSON = `
jsonb_build_object(
    'id', m.id,
    'owner_id', m.owner_id,
    'can_edit', app.can_edit_memory($1,m),
    'owner_name', (
        SELECT display_name
        FROM app.subjects
        WHERE id = m.owner_id
    ),
    'created_by', m.created_by,
    'creator_name', coalesce((SELECT display_name FROM app.subjects
        WHERE id=m.created_by AND state='ACTIVE' AND NOT tombstoned),''),
    'title', m.title,
    'body_markdown', m.body_markdown,
    'category_id', m.access_category_id,
    'state', m.state,
    'version', m.version,
    'created_at', m.created_at,
    'updated_at', m.updated_at,
    'purge_after', m.purge_after,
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
    'tag_ids', coalesce(
        (
            SELECT jsonb_agg(
                    mt.tag_id
                    ORDER BY mt.tag_id
                )
            FROM app.memory_tags mt
            WHERE mt.memory_id = m.id
        ),
        '[]'
    ),
    'collection_ids', coalesce(
        (
            SELECT jsonb_agg(
                    cm.collection_id
                    ORDER BY cm.collection_id
                )
            FROM app.collection_memories cm
                JOIN app.collections c ON c.id=cm.collection_id
            WHERE cm.memory_id = m.id AND (m.owner_id=$1 OR app.can_view_collection($1,c,m.state))
        ),
        '[]'
    ),
    'media', coalesce((
      SELECT jsonb_agg(jsonb_build_object(
       'id',a.id,'state',a.state,'kind',a.kind,
       'source_quality',coalesce(a.descriptor->>'source_quality','ORIGINAL'),
       'caption',a.caption,'display_name',a.display_name,'version',a.version,
       'original_available',a.owner_id=$1 AND coalesce((a.descriptor->>'original_available')::boolean,false),
       'retryable',a.owner_id=$1 AND a.state='FAILED' AND coalesce((a.descriptor->>'retryable')::boolean,false),
       'failure_code',CASE WHEN a.owner_id=$1 THEN a.failure_code ELSE NULL END,
       'variants',coalesce((SELECT jsonb_agg(jsonb_build_object(
        'id',v->'id','role',v->'role','mime',v->'mime','bytes',v->'bytes','width',v->'width','height',v->'height'
       ) ORDER BY v->>'role') FROM jsonb_array_elements(coalesce(a.descriptor->'variants','[]'::jsonb)) v),'[]'::jsonb)
      ) ORDER BY a.position,a.id)
      FROM app.attachment_slots a WHERE a.memory_id=m.id AND NOT a.terminal AND a.memory_generation=m.lifecycle_generation AND
       (a.state='READY' OR (app.can_edit_memory($1,m) AND a.state IN('AWAITING_UPLOAD','VERIFYING','PROCESSING','FAILED')))
    ),'[]'::jsonb)
)
`
