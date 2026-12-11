package postgres

import (
	"context"
	"strings"
	"time"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
)

func (s *Store) MemoryActivity(ctx context.Context, actor, id string, q paging.Query) ([]memory.Activity, error) {
	if err := s.requireReadableMemory(ctx, actor, "", id); err != nil {
		return nil, err
	}
	return s.activityRows(ctx, "", id, q)
}

func (s *Store) requireReadableMemory(ctx context.Context, actor, owner, id string) error {
	var allowed bool
	err := s.Pool.QueryRow(ctx, `SELECT true FROM app.memories m WHERE m.id=$2 AND app.can_view_memory($1,m)
  AND ($3='' OR m.owner_id=NULLIF($3,'')::uuid)`, actor, id, owner).Scan(&allowed)
	return Translate(err)
}

func activityPosition(q paging.Query) (time.Time, string, error) {
	if q.After == "" {
		return q.Cutoff, "ffffffff-ffff-ffff-ffff-ffffffffffff", nil
	}
	stamp, id, ok := strings.Cut(q.After, "|")
	parsed, err := time.Parse(time.RFC3339Nano, stamp)
	if !ok || err != nil || parsed.After(q.Cutoff) || !canonicalID(id) || parsed.UTC().Format(time.RFC3339Nano) != stamp {
		return time.Time{}, "", fault.New("invalid_cursor")
	}
	return parsed, id, nil
}

func (s *Store) activityRows(ctx context.Context, owner, id string, q paging.Query) ([]memory.Activity, error) {
	afterTime, afterID, err := activityPosition(q)
	if err != nil {
		return nil, err
	}

	rows, err := s.Pool.Query(ctx, `
WITH matching AS MATERIALIZED (
    SELECT e.id, e.owner_id, e.actor_id, e.action, e.safe_details, e.created_at
    FROM app.audit_events e
    WHERE e.memory_id = $1 AND e.created_at <= $2
        AND (e.created_at, e.id) < ($3, $4::uuid)
        AND e.action IN (
            'memory.created', 'memory.imported', 'memory.updated', 'memory.publish',
            'memory.unpublish', 'memory.trash', 'memory.restore', 'memory.media_reordered',
            'media.updated', 'media.purge_requested', 'attachment.bound'
        )
    ORDER BY e.created_at DESC, e.id DESC
    LIMIT $5
), integrity AS MATERIALIZED (
    SELECT NOT EXISTS (
        SELECT 1 FROM matching WHERE $6 <> '' AND owner_id <> NULLIF($6, '')::uuid
    ) AS valid
)
SELECT integrity.valid, e.id::text, e.actor_id::text,
    CASE WHEN s.state = 'ACTIVE' AND NOT s.tombstoned AND app.live_subject(s.id)
        THEN s.display_name ELSE '' END,
    coalesce(e.action, ''), coalesce(e.safe_details->'fields', '[]'::jsonb),
    coalesce(e.created_at, 'epoch'::timestamptz)
FROM integrity
LEFT JOIN matching e ON integrity.valid
LEFT JOIN app.subjects s ON s.id = e.actor_id
ORDER BY e.created_at DESC, e.id DESC`, id, q.Cutoff, afterTime, afterID, q.Limit+1, owner)
	if err != nil {
		return nil, Translate(err)
	}
	defer rows.Close()
	items := []memory.Activity{}
	for rows.Next() {
		var item memory.Activity
		var valid bool
		var key *string
		if err := rows.Scan(&valid, &key, &item.ActorID, &item.ActorName, &item.Action, &item.Fields, &item.CreatedAt); err != nil {
			return nil, Translate(err)
		}
		if !valid {
			return nil, fault.New("dependency_unavailable")
		}
		if key == nil {
			continue
		}
		item.ID = *key
		items = append(items, item)
	}
	return items, Translate(rows.Err())
}
