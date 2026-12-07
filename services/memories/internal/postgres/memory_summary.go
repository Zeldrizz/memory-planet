package postgres

// Summary fields are selected in SQL: a list must not build full attachment
// arrays or transfer complete bodies merely to discard them in Go.
const memorySummaryJSON = `
jsonb_build_object(
    'id', m.id,
    'owner_id', m.owner_id,
    'created_by', m.created_by,
    'creator_name', coalesce((
        SELECT display_name FROM app.subjects
        WHERE id=m.created_by AND state='ACTIVE' AND NOT tombstoned
    ), ''),
    'title', m.title,
    'body_excerpt', CASE WHEN m.state='TRASHED' THEN '' ELSE left(m.body_markdown, $23) END,
    'state', m.state,
    'version', m.version,
    'created_at', m.created_at,
    'location', CASE
        WHEN m.state='TRASHED' OR m.approved_location IS NULL THEN NULL
        ELSE jsonb_build_object(
            'lon', ST_X(m.approved_location),
            'lat', ST_Y(m.approved_location),
            'source', m.location_source,
            'accuracy_m', m.location_accuracy_m,
            'place_label', left(m.place_label, $24)
        )
    END,
    'capture_time', CASE
        WHEN m.state='TRASHED' OR m.capture_local IS NULL THEN NULL
        ELSE jsonb_build_object(
            'local', to_char(m.capture_local, 'YYYY-MM-DD"T"HH24:MI:SS'),
            'precision', m.capture_precision
        )
    END,
    'cover', (
        SELECT jsonb_build_object('asset_id', a.id, 'variant_id', v->>'id')
        FROM app.attachment_slots a
        CROSS JOIN LATERAL jsonb_array_elements(coalesce(a.descriptor->'variants','[]'::jsonb)) v
        WHERE a.memory_id=m.id AND m.state<>'TRASHED'
            AND a.memory_generation=m.lifecycle_generation AND a.state='READY' AND NOT a.terminal
            AND ((a.kind='IMAGE' AND v->>'role' IN ('THUMBNAIL','DISPLAY'))
                OR (a.kind='VIDEO' AND v->>'role'='POSTER'))
        ORDER BY CASE WHEN a.kind='IMAGE' THEN 0 ELSE 1 END,
            a.position, a.id, CASE WHEN v->>'role'='THUMBNAIL' THEN 0 ELSE 1 END, v->>'id'
        LIMIT 1
    )
)
`
