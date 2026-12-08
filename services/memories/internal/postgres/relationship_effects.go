package postgres

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
)

// Fresh request facts and UUID-ordered account locks serialize these effects
// with album grants and account deletion on this primary. Foreign retained
// group rows are not authority: only owners assigned to this participant change.
func applyRelation(ctx context.Context, s *Store, w relationCommand, owners []string) error {
	tx, ok := s.Pool.(pgx.Tx)
	if !ok {
		return fault.New("dependency_unavailable")
	}
	users := []string{w.actor, w.input.Peer}
	slices.Sort(users)
	if err := lockCommandSubjects(ctx, tx, memory.Command{Actor: w.actor, LockUsers: []string{w.input.Peer}}, users); err != nil {
		return err
	}
	action, kind, version := "person."+strings.ToLower(w.input.Action), "user", int64(0)
	var err error
	switch w.input.Action {
	case "REQUEST":
		err = insertRelationship(ctx, tx, w.actor, w.input.Peer, w.resource, owners, &w.created)
		action, kind, version = "friendship.requested", "friendship", 1
	case "ACCEPT", "CANCEL":
		err = changeRelationship(ctx, tx, w.actor, w.input.Peer, w.resource, w.input.Version, w.input.Action == "ACCEPT", &w.created)
		action, kind, version = "friendship.responded", "friendship", w.input.Version+1
	default:
		err = restrictRelationship(ctx, tx, w.actor, w.input.Peer, strings.ToLower(w.input.Action), owners)
	}
	if err != nil {
		return err
	}
	for _, owner := range owners {
		if err := auditAs(ctx, tx, owner, w.actor, action, kind, w.resource, version); err != nil {
			return err
		}
	}
	return nil
}

func insertRelationship(ctx context.Context, tx pgx.Tx, actor, peer, id string, owners []string, occurredAt *time.Time) error {
	if err := unblocked(ctx, tx, actor, peer); err != nil {
		return err
	}
	var full bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM unnest($1::uuid[]) AS u(id)
        WHERE (SELECT count(*) FROM app.friendships WHERE u.id IN(user_low_id,user_high_id))>=1000)`, owners).Scan(&full); err != nil {
		return err
	}
	if full {
		return fault.New("rate_limited")
	}
	_, err := tx.Exec(ctx, `INSERT INTO app.friendships(id,user_low_id,user_high_id,requested_by,state,created_at)
        VALUES($1,least($2::uuid,$3::uuid),greatest($2::uuid,$3::uuid),$2,'PENDING',coalesce($4::timestamptz,now()))`, id, actor, peer, occurredAt)
	return err
}

func changeRelationship(ctx context.Context, tx pgx.Tx, actor, peer, id string, version int64, accept bool, occurredAt *time.Time) error {
	var state, requested string
	var actual int64
	if err := tx.QueryRow(ctx, `SELECT state,requested_by::text,version FROM app.friendships
        WHERE id=$1 AND user_low_id=least($2::uuid,$3::uuid) AND user_high_id=greatest($2::uuid,$3::uuid)
        FOR UPDATE`, id, actor, peer).Scan(&state, &requested, &actual); err != nil {
		return err
	}
	if actual != version {
		return fault.New("version_conflict")
	}
	if state != "PENDING" {
		return fault.New("state_conflict")
	}
	if !accept {
		_, err := tx.Exec(ctx, `DELETE FROM app.friendships WHERE id=$1`, id)
		return err
	}
	if requested == actor {
		return fault.New("operation_not_allowed")
	}
	if err := unblocked(ctx, tx, actor, peer); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE app.friendships SET state='ACCEPTED',accepted_at=coalesce($2::timestamptz,now()),version=version+1 WHERE id=$1`, id, occurredAt)
	return err
}

func restrictRelationship(ctx context.Context, tx pgx.Tx, actor, peer, action string, owners []string) error {
	if action == "unblock" {
		_, err := tx.Exec(ctx, `DELETE FROM app.user_blocks WHERE blocker_id=$1 AND blocked_id=$2`, actor, peer)
		return err
	}
	if action != "block" && action != "unfriend" {
		return fault.New("invalid_request")
	}
	if action == "block" {
		if _, err := tx.Exec(ctx, `INSERT INTO app.user_blocks(blocker_id,blocked_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, actor, peer); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, `DELETE FROM app.friendships
        WHERE user_low_id=least($1::uuid,$2::uuid) AND user_high_id=greatest($1::uuid,$2::uuid)`, actor, peer); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `WITH removed AS (
        DELETE FROM app.audience_group_members WHERE owner_id=ANY($3::uuid[])
            AND ((owner_id=$1 AND member_user_id=$2) OR (owner_id=$2 AND member_user_id=$1)) RETURNING group_id
        ) UPDATE app.audience_groups SET version=version+1,updated_at=now() WHERE id IN(SELECT group_id FROM removed)`, actor, peer, owners)
	return err
}
