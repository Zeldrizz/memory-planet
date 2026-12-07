package postgres

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/fault"

	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/paging"
	security "memoryplanet/platform/securetoken"
)

func (s *Store) SocialList(
	ctx context.Context,
	actor, kind, direction string,
	q paging.Query,
) ([]json.RawMessage, error) {
	query := ""
	switch kind {
	case "friends", "requests":
		state := "ACCEPTED"
		if kind == "requests" {
			state = "PENDING"
		}
		query = `
		SELECT jsonb_build_object(
		        'id', f.id,
		        'version', f.version,
		        'state', f.state,
		        'requested_by', f.requested_by,
		        'user_id', u.id,
		        'handle', u.handle,
		        'display_name', u.display_name,
		        'avatar', u.avatar,
		        'created_at', f.created_at
		    )
		FROM app.friendships f
		    JOIN app.subjects u ON u.id = CASE
		        WHEN f.user_low_id = $1 THEN f.user_high_id
		        ELSE f.user_low_id
		    END
		WHERE $1 IN (f.user_low_id, f.user_high_id)
		    AND f.state = '` + state + `'
		    AND u.state = 'ACTIVE' AND app.live_subject(u.id)
		`
		if kind == "requests" {
			if direction == "outgoing" {
				query += ` AND f.requested_by=$1`
			} else {
				query += ` AND f.requested_by<>$1`
			}
		}
		query += ` AND ($2='' OR f.id>NULLIF($2,'')::uuid) AND f.created_at<=$3 ORDER BY f.id LIMIT $4`
	case "blocks":
		query = `
		SELECT jsonb_build_object(
		        'user_id', u.id,
		        'handle', u.handle,
		        'display_name', u.display_name,
		        'avatar', u.avatar,
		        'created_at', b.created_at
		    )
		FROM app.user_blocks b
		    JOIN app.subjects u ON u.id = b.blocked_id
		WHERE b.blocker_id = $1
		    AND (
		        $2 = ''
		        OR b.blocked_id > NULLIF($2, '')::uuid
		    )
		    AND b.created_at <= $3
		ORDER BY b.blocked_id
		LIMIT $4
		`
	default:
		return nil, fault.New("invalid_request")
	}
	return s.jsonRows(ctx, query, actor, q.After, q.Cutoff, q.Limit+1)
}

func (s *Store) jsonRows(ctx context.Context, query string, args ...any) ([]json.RawMessage, error) {
	rows, e := s.Pool.Query(ctx, query, args...)
	if e != nil {
		return nil, Translate(e)
	}
	defer rows.Close()
	items := []json.RawMessage{}
	for rows.Next() {
		var b json.RawMessage
		if e = rows.Scan(&b); e != nil {
			return nil, e
		}
		items = append(items, b)
	}
	return items, Translate(rows.Err())
}

// FriendRequest receives an ID resolved by Identity before entering the request
// transaction. A stale local handle projection cannot target a different user.
func (s *Store) FriendRequest(ctx context.Context, c memory.Command, target string) (memory.Mutation, error) {
	if parsed, err := uuid.Parse(target); err != nil || parsed == uuid.Nil || parsed.String() != target {
		return memory.Mutation{}, fault.New("invalid_request")
	}
	if target == c.Actor {
		return memory.Mutation{}, fault.New("operation_not_allowed")
	}
	c.LockUsers = []string{target}
	return s.command(ctx, c, func(tx pgx.Tx) (memory.Mutation, error) {
		if e := unblocked(ctx, tx, c.Actor, target); e != nil {
			return memory.Mutation{}, e
		}
		var count int
		if e := tx.QueryRow(ctx, `SELECT count(*) FROM app.friendships WHERE $1 IN(user_low_id,user_high_id)`, c.Actor).
			Scan(&count); e != nil {
			return memory.Mutation{}, e
		}
		if count >= 1000 {
			return memory.Mutation{}, fault.New("rate_limited")
		}
		id := uuid.NewString()
		_, e := tx.Exec(ctx, `
		INSERT INTO
		    app.friendships (id, user_low_id, user_high_id, requested_by, state)
		VALUES
		    ($1, least($2::uuid, $3::uuid), greatest($2::uuid, $3::uuid), $2, 'PENDING')
		`, id, c.Actor, target)
		if e != nil {
			return memory.Mutation{}, e
		}
		return memory.Mutation{
			ID:     id,
			Status: 201,
		}, audit(
			ctx,
			tx,
			c.Actor,
			"friendship.requested",
			"friendship",
			id,
			1,
		)
	})
}

func unblocked(ctx context.Context, tx pgx.Tx, a, b string) error {
	var blocked bool
	if e := tx.QueryRow(ctx, `
	SELECT EXISTS (
	        SELECT 1
	        FROM app.user_blocks
	        WHERE (
	                blocker_id = $1
	                AND blocked_id = $2
	            )
	            OR (
	                blocker_id = $2
	                AND blocked_id = $1
	            )
	    )
	`, a, b).Scan(&blocked); e != nil {
		return e
	}
	if blocked {
		return fault.New("resource_not_found")
	}
	return nil
}

func (s *Store) RequestAction(
	ctx context.Context,
	c memory.Command,
	id string,
	v int64,
	accept bool,
) (memory.Mutation, error) {
	var peer string
	e := s.Pool.QueryRow(ctx, `
	SELECT CASE
	        WHEN user_low_id = $1 THEN user_high_id
	        ELSE user_low_id
	    END::text
	FROM app.friendships
	WHERE id = $2
	    AND $1 IN (user_low_id, user_high_id)
	`, c.Actor, id).Scan(&peer)
	if e != nil {
		if e == pgx.ErrNoRows {
			// A successful cancellation removes this row. Allow the command's
			// identifier-only replay before returning not-found for a new request.
			return s.command(ctx, c, func(pgx.Tx) (memory.Mutation, error) {
				return memory.Mutation{}, fault.New("resource_not_found")
			})
		}
		return memory.Mutation{}, Translate(e)
	}
	c.LockUsers = []string{peer}
	return s.command(ctx, c, func(tx pgx.Tx) (memory.Mutation, error) {
		out := memory.Mutation{ID: id, Status: 204}
		var state, requested string
		var actual int64
		if e := tx.QueryRow(ctx, `
		SELECT state,
		    requested_by::text,
		    version
		FROM app.friendships
		WHERE id = $1
		    AND $2 IN (user_low_id, user_high_id)
		FOR UPDATE
		`, id, c.Actor).Scan(&state, &requested, &actual); e != nil {
			return out, e
		}
		if actual != v {
			return out, fault.New("version_conflict")
		}
		if state != "PENDING" {
			return out, fault.New("state_conflict")
		}
		if accept {
			if requested == c.Actor {
				return out, fault.New("operation_not_allowed")
			}
			if e := unblocked(ctx, tx, c.Actor, peer); e != nil {
				return out, e
			}
			_, e = tx.Exec(
				ctx,
				`UPDATE app.friendships SET state='ACCEPTED',accepted_at=now(),version=version+1 WHERE id=$1`,
				id,
			)
			out.Status = 200
		} else {
			_, e = tx.Exec(ctx, `DELETE FROM app.friendships WHERE id=$1`, id)
		}
		if e != nil {
			return out, e
		}
		return out, audit(ctx, tx, c.Actor, "friendship.responded", "friendship", id, v+1)
	})
}

func (s *Store) Friendship(ctx context.Context, actor, id string) (json.RawMessage, error) {
	var b json.RawMessage
	e := s.Pool.QueryRow(ctx, `
	SELECT jsonb_build_object(
	        'id', id,
	        'version', version,
	        'state', state,
	        'requested_by', requested_by,
	        'user_id', CASE
	            WHEN user_low_id = $1 THEN user_high_id
	            ELSE user_low_id
	        END
	    )
	FROM app.friendships
	WHERE id = $2
	    AND $1 IN (user_low_id, user_high_id)
	`, actor, id).Scan(&b)
	return b, Translate(e)
}

func (s *Store) RestrictPerson(
	ctx context.Context,
	c memory.Command,
	peer, action string,
	keys security.Keyring,
) (memory.Mutation, error) {
	if peer == c.Actor {
		return memory.Mutation{}, fault.New("operation_not_allowed")
	}
	c.LockUsers = []string{peer}
	return s.command(ctx, c, func(tx pgx.Tx) (memory.Mutation, error) {
		out := memory.Mutation{ID: peer, Status: 204}
		if action == "unblock" {
			_, e := tx.Exec(
				ctx,
				`DELETE FROM app.user_blocks WHERE blocker_id=$1 AND blocked_id=$2`,
				c.Actor,
				peer,
			)
			return out, e
		}
		if action == "block" {
			if _, e := tx.Exec(
				ctx,
				`INSERT INTO app.user_blocks(blocker_id,blocked_id) VALUES($1,$2) ON CONFLICT DO NOTHING`,
				c.Actor,
				peer,
			); e != nil {
				return out, e
			}
		}
		if _, e := tx.Exec(ctx, `
		DELETE FROM app.friendships
		WHERE user_low_id = least($1::uuid, $2::uuid)
		    AND user_high_id = greatest($1::uuid, $2::uuid)
		`, c.Actor, peer); e != nil {
			return out, e
		}
		if _, e := tx.Exec(ctx, `
		WITH
		    removed AS (
		        DELETE FROM app.audience_group_members
		        WHERE (
		                owner_id = $1
		                AND member_user_id = $2
		            )
		            OR (
		                owner_id = $2
		                AND member_user_id = $1
		            )
		        RETURNING group_id
		    )
		UPDATE app.audience_groups
		SET version = version + 1,
		    updated_at = now()
		WHERE id IN (
		        SELECT group_id
		        FROM removed
		    )
		`, c.Actor, peer); e != nil {
			return out, e
		}
		var e error
		out.OperationID, e = privacyIntent(
			ctx,
			tx,
			keys,
			c.Actor,
			"PERSON_"+strings.ToUpper(action),
			map[string]string{"peer_id": peer},
		)
		out.Status = 202
		if e != nil {
			return out, e
		}
		return out, audit(ctx, tx, c.Actor, "person."+action, "user", peer, 0)
	})
}

func (s *Store) GroupMembers(
	ctx context.Context,
	actor, id string,
	q paging.Query,
) ([]json.RawMessage, error) {
	if _, e := s.Library(ctx, actor, library.Group, id); e != nil {
		return nil, e
	}
	return s.jsonRows(ctx, `
	SELECT jsonb_build_object(
	        'user_id', u.id,
	        'handle', u.handle,
	        'display_name', u.display_name,
	        'avatar', u.avatar
	    )
	FROM app.audience_group_members gm
	    JOIN app.subjects u ON u.id = gm.member_user_id
	WHERE gm.owner_id = $1
	    AND gm.group_id = $2
	    AND app.live_subject(u.id)
	    AND (
	        $3 = ''
	        OR gm.member_user_id > NULLIF($3, '')::uuid
	    )
	    AND gm.created_at <= $4
	ORDER BY gm.member_user_id
	LIMIT $5
	`, actor, id, q.After, q.Cutoff, q.Limit+1)
}

func (s *Store) SetMembership(
	ctx context.Context,
	c memory.Command,
	id, peer string,
	v int64,
	add bool,
	keys security.Keyring,
) (memory.Mutation, error) {
	if peer == c.Actor {
		return memory.Mutation{}, fault.New("operation_not_allowed")
	}
	c.LockUsers = []string{peer}
	return s.command(ctx, c, func(tx pgx.Tx) (memory.Mutation, error) {
		out := memory.Mutation{ID: id, Status: 200}
		if e := lockLibrary(ctx, tx, c.Actor, id, library.Group, v); e != nil {
			return out, e
		}
		if add {
			if e := unblocked(ctx, tx, c.Actor, peer); e != nil {
				return out, e
			}
			var accepted bool
			if e := tx.QueryRow(ctx, `
			SELECT EXISTS (
			        SELECT 1
			        FROM app.friendships
			        WHERE user_low_id = least($1::uuid, $2::uuid)
			            AND user_high_id = greatest($1::uuid, $2::uuid)
			            AND state = 'ACCEPTED'
			    )
			`, c.Actor, peer).Scan(&accepted); e != nil {
				return out, e
			}
			if !accepted {
				return out, fault.New("operation_not_allowed")
			}
			if _, e := tx.Exec(ctx, `
			INSERT INTO
			    app.audience_group_members (owner_id, group_id, member_user_id)
			VALUES
			    ($1, $2, $3)
			ON CONFLICT DO NOTHING
			`, c.Actor, id, peer); e != nil {
				return out, e
			}
		} else {
			if _, e := tx.Exec(
				ctx,
				`DELETE FROM app.audience_group_members WHERE owner_id=$1 AND group_id=$2 AND member_user_id=$3`,
				c.Actor,
				id,
				peer,
			); e != nil {
				return out, e
			}
			var e error
			out.OperationID, e = privacyIntent(
				ctx,
				tx,
				keys,
				c.Actor,
				"MEMBERSHIP_REMOVE",
				map[string]string{"group_id": id, "member_id": peer},
			)
			out.Status = 202
			if e != nil {
				return out, e
			}
		}
		if _, e := tx.Exec(
			ctx,
			`UPDATE app.audience_groups SET version=version+1,updated_at=now() WHERE id=$1`,
			id,
		); e != nil {
			return out, e
		}
		return out, audit(ctx, tx, c.Actor, "group.membership_changed", "group", id, v+1)
	})
}

func (s *Store) AudiencePreview(
	ctx context.Context,
	actor, categoryID, memoryID string,
	proposed []string,
	q paging.Query,
) ([]json.RawMessage, error) {
	if memoryID != "" {
		return s.memoryAudience(ctx, actor, memoryID, q)
	}
	nodes, e := s.Library(ctx, actor, library.Category, categoryID)
	if e != nil {
		return nil, e
	}
	groups := proposed
	if proposed == nil {
		groups = nodes[0].GroupIDs
	}
	if nodes[0].Private {
		groups = []string{}
	}
	if e = library.ValidateIDs(groups); e != nil {
		return nil, e
	}
	var count int
	if e = s.Pool.QueryRow(ctx, `SELECT count(*) FROM app.audience_groups WHERE owner_id=$1 AND id=ANY($2::uuid[])`, actor, groups).
		Scan(&count); e != nil {
		return nil, Translate(e)
	}
	if count != len(groups) {
		return nil, fault.New("resource_not_found")
	}
	lifecycle := "PUBLISHED"
	if memoryID != "" {
		if e = s.Pool.QueryRow(ctx, `SELECT state FROM app.memories WHERE id=$1 AND owner_id=$2`, memoryID, actor).
			Scan(&lifecycle); e != nil {
			return nil, Translate(e)
		}
	}
	return s.jsonRows(ctx, `
	SELECT jsonb_build_object(
	        'user_id', u.id,
	        'handle', u.handle,
	        'display_name', u.display_name,
	        'avatar', u.avatar,
	        'via_groups', jsonb_agg(
	            gm.group_id
	            ORDER BY gm.group_id
	        )
	    )
	FROM app.audience_group_members gm
	    JOIN app.subjects u ON u.id = gm.member_user_id
	WHERE gm.owner_id = $1
	    AND gm.group_id = ANY ($2::uuid[])
	    AND app.can_view_policy (u.id, $1, $3, $4, $2)
	    AND (
	        $5 = ''
	        OR u.id > NULLIF($5, '')::uuid
	    )
	    AND gm.created_at <= $6
	GROUP BY u.id
	ORDER BY u.id
	LIMIT $7
	`, actor, groups, lifecycle, categoryID, q.After, q.Cutoff, q.Limit+1)
}

// FriendPreview never changes the session or permits browsing another owner's
// library. The supplied viewer is only used after verifying ownership and friendship.
func (s *Store) FriendPreview(ctx context.Context, actor, id, viewer string) (map[string]any, error) {
	var permitted, allowed bool
	err := s.Pool.QueryRow(ctx, `
	SELECT EXISTS (
	        SELECT 1
	        FROM app.friendships f
	        WHERE f.user_low_id = least($1::uuid, $3::uuid)
	            AND f.user_high_id = greatest($1::uuid, $3::uuid)
	            AND f.state = 'ACCEPTED'
	    ),
	    app.can_view_memory ($3, m)
	FROM app.memories m
	WHERE m.id = $2
	    AND m.owner_id = $1
	    AND m.state IN ('DRAFT', 'PUBLISHED')
	`, actor, id, viewer).Scan(&permitted, &allowed)
	if err != nil {
		return nil, Translate(err)
	}
	if !permitted {
		return nil, fault.New("resource_not_found")
	}
	out := map[string]any{"allowed": allowed, "viewer_id": viewer, "preview_only": true}
	if allowed {
		record, err := s.Memory(ctx, viewer, id)
		if err != nil {
			return nil, err
		}
		out["memory"] = record
	}
	return out, nil
}
