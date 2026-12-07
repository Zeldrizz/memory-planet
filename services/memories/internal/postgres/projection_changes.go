package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/discovery"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

func recordProjectionChange(
	ctx context.Context,
	tx pgx.Tx,
	owner string,
	revision int64,
	kind, id string,
) error {
	var memoryID *string
	reset := false
	switch kind {
	case "memory":
		memoryID = &id
	// These mutations may change filters or ACL, which are re-evaluated by
	// Memories. They cannot add or move a published point in this projection.
	case "tag", "collection", "category", "group", "user", "friendship", "media":
	default:
		reset = true
	}
	if _, err := tx.Exec(
		ctx,
		`INSERT INTO app.projection_changes(owner_id,revision,memory_id,requires_snapshot)VALUES($1,$2,$3,$4)`,
		owner,
		revision,
		memoryID,
		reset,
	); err != nil {
		return err
	}
	// At most one old entry per mutation; no unbounded deletion in request SQL.
	_, err := tx.Exec(
		ctx,
		`DELETE FROM app.projection_changes WHERE owner_id=$1 AND revision=$2`,
		owner,
		revision-wire.HistorySize,
	)
	return err
}

func (s *Store) ProjectionDelta(
	ctx context.Context,
	status identity.AccountStatus,
	q wire.DeltaQuery,
) (wire.DeltaPage, error) {
	out := wire.DeltaPage{
		Revision:     wire.Revision{OwnerID: status.ID, RecoveryEpoch: s.Epoch},
		FromRevision: q.AfterRevision,
		ChangedIDs:   []string{},
		Items:        []wire.Point{},
	}
	if q.RecoveryEpoch != s.Epoch || q.AfterRevision < 1 || q.Generation < 1 ||
		status.Generation != q.Generation {
		return out, fault.New("version_conflict")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := refreshSubject(ctx, tx, status); err != nil {
			return err
		}
		var state string
		if err := tx.QueryRow(ctx, `SELECT generation,tombstoned,state FROM app.subjects WHERE id=$1 FOR UPDATE`, status.ID).
			Scan(&out.Generation, &out.Tombstoned, &state); err != nil {
			return err
		}
		if out.Generation != q.Generation {
			return fault.New("version_conflict")
		}
		if err := tx.QueryRow(ctx, `SELECT spatial_revision FROM app.owner_revisions WHERE owner_id=$1 FOR SHARE`, status.ID).
			Scan(&out.Revision.Revision); err != nil {
			return err
		}
		distance := out.Revision.Revision - q.AfterRevision
		if out.Tombstoned || state != "ACTIVE" || distance < 0 || distance > wire.DeltaSize {
			return nil
		}
		rows, err := tx.Query(
			ctx,
			`SELECT revision,memory_id::text,requires_snapshot FROM app.projection_changes
   WHERE owner_id=$1 AND revision>$2 AND revision<=$3 ORDER BY revision LIMIT $4`,
			status.ID,
			q.AfterRevision,
			out.Revision.Revision,
			wire.DeltaSize,
		)
		if err != nil {
			return err
		}
		expected := q.AfterRevision + 1
		seen := make(map[string]bool)
		complete := true
		for rows.Next() {
			var revision int64
			var id *string
			var reset bool
			if err = rows.Scan(&revision, &id, &reset); err != nil {
				rows.Close()
				return err
			}
			if revision != expected || reset {
				complete = false
			}
			expected = revision + 1
			if id != nil && !seen[*id] {
				seen[*id] = true
				out.ChangedIDs = append(out.ChangedIDs, *id)
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if !complete || expected != out.Revision.Revision+1 {
			out.ChangedIDs = []string{}
			return nil
		}
		rows, err = tx.Query(
			ctx,
			`SELECT id::text,ST_X(approved_location),ST_Y(approved_location) FROM app.memories
   WHERE owner_id=$1 AND id=ANY($2::uuid[]) AND state='PUBLISHED' ORDER BY id`,
			status.ID,
			out.ChangedIDs,
		)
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
		out.Complete = true
		return nil
	})
	return out, err
}
