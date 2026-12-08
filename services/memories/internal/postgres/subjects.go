package postgres

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/platform/fault"
)

func (s *Store) RelatedSubjects(ctx context.Context, actor, after string, limit int) ([]string, error) {
	if limit < 1 || limit > 200 {
		return nil, fault.New("invalid_request")
	}
	rows, err := s.Pool.Query(ctx, `WITH related AS (
  SELECT CASE WHEN user_low_id=$1 THEN user_high_id ELSE user_low_id END AS id
   FROM app.friendships WHERE $1 IN(user_low_id,user_high_id)
  UNION SELECT member_user_id FROM app.audience_group_members WHERE owner_id=$1
  UNION SELECT owner_id FROM app.audience_group_members WHERE member_user_id=$1
  UNION SELECT blocked_id FROM app.user_blocks WHERE blocker_id=$1
  UNION SELECT blocker_id FROM app.user_blocks WHERE blocked_id=$1
  UNION SELECT c.owner_id FROM app.collection_memories cm JOIN app.collections c ON c.id=cm.collection_id WHERE cm.owner_id=$1
  UNION SELECT CASE WHEN f.user_low_id=c.owner_id THEN f.user_high_id ELSE f.user_low_id END
    FROM app.collection_memories cm JOIN app.collections c ON c.id=cm.collection_id
    JOIN app.friendships f ON c.owner_id IN(f.user_low_id,f.user_high_id) WHERE cm.owner_id=$1
  UNION SELECT cm.owner_id FROM app.collection_memories cm JOIN app.collections c ON c.id=cm.collection_id
    WHERE c.owner_id=$1 OR EXISTS (SELECT 1 FROM app.friendships f WHERE $1 IN(f.user_low_id,f.user_high_id) AND c.owner_id IN(f.user_low_id,f.user_high_id))
 ) SELECT id::text FROM related WHERE ($2='' OR id>nullif($2,'')::uuid) ORDER BY id LIMIT $3`, actor, after, limit)
	if err != nil {
		return nil, Translate(err)
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, Translate(rows.Err())
}

// WithRequest commits profile refresh and all domain commands together. No
// network calls are allowed in fn. An expired snapshot or a durable tombstone
// denies access; a pooled connection never retains another request's audience.
func (s *Store) WithRequest(ctx context.Context, snapshot access.Snapshot, fn func(*Store) error) error {
	if snapshot.Actor == "" || time.Since(snapshot.CheckedAt) > 5*time.Second ||
		time.Until(snapshot.CheckedAt) > time.Second {
		return fault.New("dependency_unavailable")
	}
	authorized := false
	for _, status := range snapshot.Statuses {
		if status.ID == snapshot.Actor && status.State == "ACTIVE" && status.Provisioned && !status.Blocked {
			authorized = true
		}
	}
	if !authorized {
		return fault.New("authentication_required")
	}
	// Each primary may prepare its own request concurrently from the same facts.
	snapshot.Statuses = slices.Clone(snapshot.Statuses)
	snapshot.Profiles = slices.Clone(snapshot.Profiles)
	slices.SortFunc(snapshot.Statuses, func(a, b wire.AccountStatus) int { return cmp.Compare(a.ID, b.ID) })
	slices.SortFunc(snapshot.Profiles, func(a, b wire.ProfileCard) int { return cmp.Compare(a.ID, b.ID) })
	return s.InTx(ctx, func(tx pgx.Tx) error {
		var frozen bool
		if err := tx.QueryRow(ctx, `SELECT restore_required FROM app.runtime_control WHERE singleton FOR SHARE`).
			Scan(&frozen); err != nil {
			return err
		}
		if frozen {
			return fault.New("dependency_unavailable")
		}
		allowed := []string{}
		for _, status := range snapshot.Statuses {
			if err := refreshSubject(ctx, tx, status); err != nil {
				return err
			}
			if status.State == "ACTIVE" && status.Provisioned {
				allowed = append(allowed, status.ID)
			}
		}
		for _, profile := range snapshot.Profiles {
			// The predicate before UPDATE avoids locking unchanged rows on every read.
			if _, err := tx.Exec(
				ctx,
				`UPDATE app.subjects SET handle=$2,display_name=$3,avatar=$4,profile_version=$5
    WHERE id=$1 AND NOT tombstoned AND profile_version<$5`,
				profile.ID,
				profile.Handle,
				profile.DisplayName,
				profile.Avatar,
				profile.Version,
			); err != nil {
				return err
			}
		}
		raw, err := json.Marshal(allowed)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`SELECT set_config('app.readable_owners',$1,true)`,
			string(raw),
		); err != nil {
			return err
		}
		var usable bool
		if err = tx.QueryRow(ctx, `SELECT state='ACTIVE' AND NOT tombstoned AND app.live_subject(id)
   FROM app.subjects WHERE id=$1`, snapshot.Actor).Scan(&usable); err != nil {
			return err
		}
		if !usable {
			return fault.New("authentication_required")
		}
		return fn(&Store{Pool: tx, Epoch: s.Epoch, Actor: snapshot.Actor})
	})
}

func refreshSubject(ctx context.Context, tx pgx.Tx, status wire.AccountStatus) error {
	_, err := tx.Exec(ctx, `INSERT INTO app.subjects(id,state,generation,version,provisioned,tombstoned)
  SELECT $1,$2,$3,$4,$5,$6 WHERE NOT EXISTS(
   SELECT 1 FROM app.subjects WHERE id=$1 AND (tombstoned OR generation>$3 OR
    (generation=$3 AND version>=$4 AND (provisioned OR NOT $5))))
  ON CONFLICT(id) DO UPDATE SET state=excluded.state,generation=excluded.generation,
   version=excluded.version,provisioned=excluded.provisioned,tombstoned=excluded.tombstoned,updated_at=now(),
   handle=CASE WHEN excluded.tombstoned THEN NULL ELSE app.subjects.handle END,
   display_name=CASE WHEN excluded.tombstoned THEN 'Deleted account' ELSE app.subjects.display_name END,
   avatar=CASE WHEN excluded.tombstoned THEN 'planet-sage' ELSE app.subjects.avatar END
  WHERE NOT app.subjects.tombstoned AND app.subjects.generation<=excluded.generation
   AND app.subjects.version<=excluded.version`, status.ID, status.State, status.Generation, status.Version,
		status.Provisioned, status.State == "DELETING" || status.State == "DELETED")
	return err
}
