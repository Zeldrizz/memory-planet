package postgres

import (
	"context"
	"encoding/json"
)

// ProfileByID receives the authoritative handle lookup result from Identity.
// Memories applies its own blocking policy before exposing the public card.
func (s *Store) ProfileByID(ctx context.Context, actor, target string) (json.RawMessage, error) {
	var result json.RawMessage
	err := s.Pool.QueryRow(ctx, `
	SELECT jsonb_build_object(
	        'id', u.id,
	        'handle', u.handle,
	        'display_name', u.display_name,
	        'avatar', u.avatar,
	        'relationship_status', CASE
	            WHEN u.id = $1 THEN 'SELF'
	            ELSE coalesce(
	                (
	                    SELECT CASE
	                            WHEN f.state = 'ACCEPTED' THEN 'ACCEPTED'
	                            WHEN f.requested_by = $1 THEN 'PENDING_OUTGOING'
	                            ELSE 'PENDING_INCOMING'
	                        END
	                    FROM app.friendships f
	                    WHERE
	                        (f.user_low_id, f.user_high_id) = (least(u.id, $1::uuid), greatest(u.id, $1::uuid))
	                ),
	                'NONE'
	            )
	        END
	    )
	FROM app.subjects u
	WHERE u.id = $2 AND app.live_subject(u.id)
	    AND u.state = 'ACTIVE'
	    AND NOT EXISTS (
	        SELECT 1
	        FROM app.user_blocks b
	        WHERE (
	                b.blocker_id = $1
	                AND b.blocked_id = u.id
	            )
	            OR (
	                b.blocker_id = u.id
	                AND b.blocked_id = $1
	            )
	    )
	`, actor, target).Scan(&result)
	return result, Translate(err)
}
