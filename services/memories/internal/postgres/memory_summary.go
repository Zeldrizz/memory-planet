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
        SELECT jsonb_build_object('owner_id', cover.owner_id, 'asset_id', cover.asset_id, 'variant_id', cover.variant_id)
        FROM (` + memoryCoverSelection + `) cover
        WHERE m.state<>'TRASHED'
    )
)
`
