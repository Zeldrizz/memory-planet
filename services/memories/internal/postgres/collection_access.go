package postgres

import (
	"context"
	"encoding/json"

	"memoryplanet/platform/paging"
)

func (s *Store) memoryAudience(ctx context.Context, actor, memoryID string, q paging.Query) ([]json.RawMessage, error) {
	return s.memoryAudienceRows(ctx, actor, memoryID, q, nil)
}

func (s *Store) memoryAudienceRows(ctx context.Context, actor, memoryID string, q paging.Query, ids []string) ([]json.RawMessage, error) {
	var exists bool
	if err := s.Pool.QueryRow(ctx, `SELECT true FROM app.memories WHERE id=$1 AND owner_id=$2`, memoryID, actor).Scan(&exists); err != nil {
		return nil, Translate(err)
	}
	return s.jsonRows(ctx, `
        WITH audience_owners AS (
            SELECT owner_id AS id FROM app.memories WHERE id=$2 AND owner_id=$1
            UNION SELECT c.owner_id FROM app.collection_memories cm JOIN app.collections c ON c.id=cm.collection_id WHERE cm.memory_id=$2
        ), candidates AS (
            SELECT CASE WHEN f.user_low_id=o.id THEN f.user_high_id ELSE f.user_low_id END AS id
            FROM audience_owners o JOIN app.friendships f ON o.id IN(f.user_low_id,f.user_high_id)
            WHERE f.state='ACCEPTED' AND f.created_at<=$4
            UNION SELECT id FROM audience_owners
        )
        SELECT jsonb_build_object('user_id',u.id,'handle',u.handle,'display_name',u.display_name,'avatar',u.avatar,'via_groups','[]'::jsonb)
        FROM app.subjects u JOIN app.memories m ON m.id=$2 AND m.owner_id=$1
        WHERE u.id<>$1 AND u.id IN(SELECT id FROM candidates) AND app.can_view_memory(u.id,m)
            AND ($3='' OR u.id>NULLIF($3,'')::uuid)
            AND ($6::uuid[] IS NULL OR u.id=ANY($6))
        ORDER BY u.id LIMIT $5`, actor, memoryID, q.After, q.Cutoff, q.Limit+1, ids)
}
