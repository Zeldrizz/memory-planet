package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/discovery"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

func RestoreProjectionProof(
	ctx context.Context,
	tx pgx.Tx,
	peer *wire.ProjectionProof,
) (wire.ProjectionProof, error) {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return wire.ProjectionProof{}, err
	}
	state, err := restoreProjectionState(ctx, tx, stamp)
	if err != nil {
		return wire.ProjectionProof{}, err
	}
	if !state.Complete {
		return wire.ProjectionProof{}, errors.New("projection inventory incomplete")
	}
	if err = validateProjectionMetadata(ctx, tx, stamp); err != nil {
		return wire.ProjectionProof{}, err
	}
	b, err := wire.NewProjectionBuilder(stamp)
	if err != nil {
		return wire.ProjectionProof{}, err
	}
	rows, err := tx.Query(ctx, `WITH entries AS (
 SELECT owner_id,record,'00000000-0000-0000-0000-000000000000'::uuid AS memory_id,
 NULL::double precision AS longitude,NULL::double precision AS latitude FROM app.restore_projection_owners WHERE restore_id=$1
 UNION ALL
 SELECT p.owner_id,o.record,p.memory_id,ST_X(p.location),ST_Y(p.location)
 FROM app.candidate_points p JOIN app.restore_projection_owners o ON o.owner_id=p.owner_id AND o.restore_id=$1
 ) SELECT record,CASE WHEN memory_id='00000000-0000-0000-0000-000000000000' THEN '' ELSE memory_id::text END,
 longitude,latitude FROM entries ORDER BY owner_id,memory_id`, stamp.RestoreID)
	if err != nil {
		return wire.ProjectionProof{}, err
	}
	for rows.Next() {
		var e wire.ProjectionEntry
		var id string
		var lon, lat *float64
		if err = rows.Scan(&e.Owner, &id, &lon, &lat); err != nil {
			break
		}
		if id != "" {
			if lon == nil || lat == nil {
				err = errors.New("projection point has no coordinates")
				break
			}
			e.Point = &discovery.Point{ID: id, Longitude: *lon, Latitude: *lat}
		}
		if err = b.Add(e); err != nil {
			break
		}
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return wire.ProjectionProof{}, err
	}
	proof := b.Seal()
	if peer == nil {
		return proof, nil
	}
	if !peer.Valid() || *peer != proof {
		return proof, errors.New("projection source agreement failed")
	}
	// Switching derived pointers is not activation. The SQL and runtime barriers
	// remain closed until the all-owner recovery coordinator verifies every gate.
	if _, err = tx.Exec(ctx, `UPDATE app.owner_segments SET revision=desired_revision,dirty=false,
 current_build=CASE WHEN tombstoned THEN NULL ELSE $1::uuid END`, stamp.RestoreID); err != nil {
		return proof, err
	}
	_, err = tx.Exec(
		ctx,
		`UPDATE app.restore_projection SET proof=$1,verified_at=now() WHERE restore_id=$2`,
		proof,
		stamp.RestoreID,
	)
	return proof, err
}
func validateProjectionMetadata(ctx context.Context, tx pgx.Tx, stamp wire.Stamp) error {
	var invalid bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(
 SELECT 1 FROM app.owner_segments s FULL JOIN (SELECT * FROM app.restore_projection_owners WHERE restore_id=$1) o ON o.owner_id=s.owner_id
 WHERE s.owner_id IS NULL OR o.owner_id IS NULL OR (o.record->>'id')::uuid<>s.owner_id
 OR (o.record->>'generation')::bigint<>s.generation OR (o.record->>'revision')::bigint<>s.desired_revision
 OR (o.record->>'tombstoned')::boolean<>s.tombstoned
 OR s.build_id IS NOT NULL OR s.lease_id IS NOT NULL
 OR (s.current_build IS NOT NULL AND (s.current_build<>$1 OR s.revision<>s.desired_revision OR s.tombstoned))
 ) OR EXISTS(SELECT 1 FROM app.candidate_points WHERE build_id<>$1)
 OR NOT EXISTS(SELECT 1 FROM app.runtime_control WHERE singleton AND restore_required AND recovery_epoch=$2)`,
		stamp.RestoreID, stamp.Epoch).Scan(&invalid)
	if err != nil {
		return err
	}
	if invalid {
		return errors.New("projection metadata differs from owner inventory")
	}
	return nil
}
