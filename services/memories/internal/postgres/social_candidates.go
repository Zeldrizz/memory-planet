package postgres

import (
	"context"

	"memoryplanet/memories/internal/library"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
)

type socialCandidate struct{ key, peer string }

func (s *Store) socialCandidates(ctx context.Context, actor string, selection socialSelection, q paging.Query) ([]socialCandidate, error) {
	statement := ""
	args := []any{actor, q.After, q.Cutoff, q.Limit + 1}
	switch selection.Kind {
	case "friends", "requests":
		state := "ACCEPTED"
		if selection.Kind == "requests" {
			state = "PENDING"
		}
		statement = `SELECT f.id::text,CASE WHEN f.user_low_id=$1 THEN f.user_high_id ELSE f.user_low_id END::text
   FROM app.friendships f WHERE $1 IN(f.user_low_id,f.user_high_id) AND f.state='` + state + `'`
		if selection.Kind == "requests" {
			if selection.Direction == "outgoing" {
				statement += ` AND f.requested_by=$1`
			} else {
				statement += ` AND f.requested_by<>$1`
			}
		}
		statement += ` AND ($2='' OR f.id>NULLIF($2,'')::uuid) AND f.created_at<=$3 ORDER BY f.id LIMIT $4`
	case "blocks":
		statement = `SELECT b.blocked_id::text,b.blocked_id::text FROM app.user_blocks b WHERE b.blocker_id=$1
   AND ($2='' OR b.blocked_id>NULLIF($2,'')::uuid) AND b.created_at<=$3 ORDER BY b.blocked_id LIMIT $4`
	case "group-members":
		if _, err := s.Library(ctx, actor, library.Group, selection.ID); err != nil {
			return nil, err
		}
		args = append(args, selection.ID)
		statement = `SELECT gm.member_user_id::text,gm.member_user_id::text FROM app.audience_group_members gm
   WHERE gm.owner_id=$1 AND gm.group_id=$5 AND ($2='' OR gm.member_user_id>NULLIF($2,'')::uuid)
    AND gm.created_at<=$3 ORDER BY gm.member_user_id LIMIT $4`
	case "category-audience":
		groups, err := s.audienceGroups(ctx, actor, selection.ID, selection.Proposed)
		if err != nil {
			return nil, err
		}
		args = append(args, groups)
		statement = `WITH members AS (SELECT DISTINCT gm.member_user_id AS id FROM app.audience_group_members gm
   WHERE gm.owner_id=$1 AND gm.group_id=ANY($5::uuid[]) AND ($2='' OR gm.member_user_id>NULLIF($2,'')::uuid)
    AND gm.created_at<=$3) SELECT members.id::text,members.id::text FROM members ORDER BY members.id LIMIT $4`
	case "memory-audience":
		if err := guardMemoryAudience(ctx, s, actor, selection.ID); err != nil {
			return nil, err
		}
		statement = `WITH peers AS (
    SELECT CASE WHEN user_low_id=$1 THEN user_high_id ELSE user_low_id END AS id FROM app.friendships
    WHERE $1 IN(user_low_id,user_high_id) AND state='ACCEPTED' AND created_at<=$3
   ) SELECT id::text,id::text FROM peers WHERE ($2='' OR peers.id>NULLIF($2,'')::uuid) ORDER BY peers.id LIMIT $4`
	default:
		return nil, fault.New("invalid_request")
	}
	rows, err := s.Pool.Query(ctx, statement, args...)
	if err != nil {
		return nil, Translate(err)
	}
	defer rows.Close()
	out := make([]socialCandidate, 0, q.Limit+1)
	for rows.Next() {
		var candidate socialCandidate
		if err := rows.Scan(&candidate.key, &candidate.peer); err != nil {
			return nil, err
		}
		out = append(out, candidate)
	}
	return out, Translate(rows.Err())
}

// Routed data requires the same owner along memory/album edges. An inconsistent
// foreign edge is an integrity failure, never permission to trust a retained
// copy of another owner's album or to return an incomplete audience.
func guardMemoryAudience(ctx context.Context, s *Store, actor, id string) error {
	var exists bool
	if err := s.Pool.QueryRow(ctx, `SELECT true FROM app.memories WHERE owner_id=$1 AND id=$2`, actor, id).Scan(&exists); err != nil {
		return Translate(err)
	}
	var foreign bool
	if err := s.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.collection_memories cm JOIN app.collections c ON c.id=cm.collection_id
    WHERE cm.memory_id=$2 AND (cm.owner_id<>$1 OR c.owner_id<>$1))`, actor, id).Scan(&foreign); err != nil {
		return err
	}
	if foreign {
		return fault.New("dependency_unavailable")
	}
	return nil
}
