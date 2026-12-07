package postgres

import (
	"context"
	"strings"
	"time"

	"github.com/google/uuid"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
)

func (s *Store) MemoryActivity(ctx context.Context, actor, id string, q paging.Query) ([]memory.Activity, error) {
	// Reads use the same current ACL and request transaction as the memory itself.
	// A valid continuation never grants access after an album invitation is revoked.
	if _, err := s.Memory(ctx, actor, id); err != nil {
		return nil, err
	}
	afterTime, afterID := q.Cutoff, "ffffffff-ffff-ffff-ffff-ffffffffffff"
	if q.After != "" {
		stamp, key, ok := strings.Cut(q.After, "|")
		parsed, err := time.Parse(time.RFC3339Nano, stamp)
		if !ok || err != nil || parsed.After(q.Cutoff) || uuid.Validate(key) != nil {
			return nil, fault.New("invalid_cursor")
		}
		afterTime, afterID = parsed, key
	}
	rows, err := s.Pool.Query(ctx, `
SELECT e.id::text,e.actor_id::text,
    CASE WHEN s.state='ACTIVE' AND NOT s.tombstoned THEN s.display_name ELSE '' END,
    e.action,coalesce(e.safe_details->'fields','[]'::jsonb),e.created_at
FROM app.audit_events e LEFT JOIN app.subjects s ON s.id=e.actor_id
WHERE e.memory_id=$1 AND e.created_at<=$2 AND (e.created_at,e.id)<($3,$4::uuid)
    AND e.action IN ('memory.created','memory.imported','memory.updated','memory.publish',
        'memory.unpublish','memory.trash','memory.restore','memory.media_reordered',
        'media.updated','media.purge_requested','attachment.bound')
ORDER BY e.created_at DESC,e.id DESC LIMIT $5`, id, q.Cutoff, afterTime, afterID, q.Limit+1)
	if err != nil {
		return nil, Translate(err)
	}
	defer rows.Close()
	items := []memory.Activity{}
	for rows.Next() {
		var item memory.Activity
		if err := rows.Scan(&item.ID, &item.ActorID, &item.ActorName, &item.Action, &item.Fields, &item.CreatedAt); err != nil {
			return nil, Translate(err)
		}
		items = append(items, item)
	}
	return items, Translate(rows.Err())
}
