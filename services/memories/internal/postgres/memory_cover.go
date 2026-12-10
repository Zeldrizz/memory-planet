package postgres

// One deterministic current-generation cover per visible memory. All map and
// list projections share this selection so their thumbnail preference agrees.
const memoryCoverSelection = `
    SELECT a.owner_id::text AS owner_id, a.id::text AS asset_id, v->>'id' AS variant_id
    FROM app.attachment_slots a
    CROSS JOIN LATERAL jsonb_array_elements(coalesce(nullif(a.descriptor->'variants','null'::jsonb),'[]'::jsonb)) v
    WHERE a.memory_id=m.id AND a.memory_generation=m.lifecycle_generation
        AND a.state='READY' AND NOT a.terminal
        AND ((a.kind='IMAGE' AND v->>'role' IN ('THUMBNAIL','DISPLAY'))
            OR (a.kind='VIDEO' AND v->>'role'='POSTER'))
    ORDER BY CASE WHEN a.kind='IMAGE' THEN 0 ELSE 1 END,
        a.position, a.id, CASE WHEN v->>'role'='THUMBNAIL' THEN 0 ELSE 1 END, v->>'id'
    LIMIT 1
`
