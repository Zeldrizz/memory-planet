package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/discovery"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

func (s *Store) projectionBarrier(ctx context.Context, tx pgx.Tx) error {
	var allowed bool
	if err := tx.QueryRow(ctx, `SELECT NOT restore_required AND (recovery_epoch IS NULL OR recovery_epoch=$1)
 FROM app.runtime_control WHERE singleton FOR SHARE`, s.Epoch).Scan(&allowed); err != nil {
		return err
	}
	if !allowed {
		return fault.New("dependency_unavailable")
	}
	return nil
}

// ProjectionOwners is a keyset recovery inventory, not an authorization source.
// Each actual snapshot checks Identity afresh before exposing any coordinates.
func (s *Store) ProjectionOwners(ctx context.Context, after string) (wire.OwnersPage, error) {
	out, err := s.projectionOwners(ctx, after, nil)
	if err != nil {
		return wire.OwnersPage{}, err
	}
	if len(out.Items) > wire.PageSize {
		out.Items = out.Items[:wire.PageSize]
		out.Next = out.Items[len(out.Items)-1].OwnerID
	}
	return out, nil
}

func (s *Store) projectionOwners(ctx context.Context, after string, buckets []int32) (wire.OwnersPage, error) {
	out := wire.OwnersPage{Items: []wire.Revision{}}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := s.projectionBarrier(ctx, tx); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT r.owner_id::text,s.generation,r.spatial_revision,s.tombstoned
   FROM app.owner_revisions r JOIN app.subjects s ON s.id=r.owner_id
   WHERE (nullif($1,'')::uuid IS NULL OR r.owner_id>nullif($1,'')::uuid)
   AND ($3::integer[] IS NULL OR r.owner_bucket=ANY($3))
   ORDER BY r.owner_id LIMIT $2`, after, wire.PageSize+1, buckets)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			item := wire.Revision{RecoveryEpoch: s.Epoch}
			if err = rows.Scan(
				&item.OwnerID,
				&item.Generation,
				&item.Revision,
				&item.Tombstoned,
			); err != nil {
				return err
			}
			out.Items = append(out.Items, item)
		}
		if err = rows.Err(); err != nil {
			return err
		}
		return nil
	})
	return out, err
}

func (s *Store) ProjectionSnapshot(
	ctx context.Context,
	status identity.AccountStatus,
	q wire.SnapshotQuery,
) (wire.SnapshotPage, error) {
	out := wire.SnapshotPage{
		Revision: wire.Revision{OwnerID: status.ID, RecoveryEpoch: s.Epoch},
		Items:    []wire.Point{},
	}
	if q.RecoveryEpoch != s.Epoch || status.Generation < 1 || status.Version < 1 {
		return out, fault.New("state_conflict")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := s.projectionBarrier(ctx, tx); err != nil {
			return err
		}
		if err := refreshSubject(ctx, tx, status); err != nil {
			return err
		}
		var state string
		if err := tx.QueryRow(ctx, `SELECT generation,tombstoned,state FROM app.subjects WHERE id=$1 FOR UPDATE`, status.ID).
			Scan(&out.Generation, &out.Tombstoned, &state); err != nil {
			return err
		}
		if out.Generation != status.Generation {
			return fault.New("version_conflict")
		}
		revision, err := readRevision(ctx, &Store{Pool: tx, Epoch: s.Epoch}, status.ID, -1)
		if err != nil {
			return err
		}
		out.Revision.Revision = revision
		if q.Revision != 0 && q.Revision != out.Revision.Revision {
			return fault.New("version_conflict")
		}
		if out.Tombstoned || state != "ACTIVE" {
			return nil
		}
		rows, err := tx.Query(ctx, `SELECT id::text,ST_X(approved_location),ST_Y(approved_location)
   FROM app.memories WHERE owner_id=$1 AND state='PUBLISHED'
   AND (nullif($2,'')::uuid IS NULL OR id>nullif($2,'')::uuid) ORDER BY id LIMIT $3`, status.ID, q.After, wire.PageSize+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var p wire.Point
			if err = rows.Scan(&p.ID, &p.Longitude, &p.Latitude); err != nil {
				return err
			}
			out.Items = append(out.Items, p)
		}
		if err = rows.Err(); err != nil {
			return err
		}
		if len(out.Items) > wire.PageSize {
			out.Items = out.Items[:wire.PageSize]
			out.Next = out.Items[len(out.Items)-1].ID
		}
		return nil
	})
	return out, err
}
