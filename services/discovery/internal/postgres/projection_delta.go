package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/discovery"
	"memoryplanet/discovery/internal/projector"
	"memoryplanet/platform/fault"
)

func (s *Store) ApplyDelta(ctx context.Context, b projector.Build, p wire.DeltaPage) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		var desired int64
		err := tx.QueryRow(ctx, `SELECT desired_revision FROM app.owner_segments WHERE owner_id=$1 AND generation=$2
   AND lease_id=$3 AND lease_until>now() AND build_id=$4 AND current_build=$5 AND revision=$6 AND NOT tombstoned FOR UPDATE`, b.OwnerID, b.Generation, b.LeaseID, b.ID, b.BaseID, b.BaseRevision).
			Scan(&desired)
		if errors.Is(err, pgx.ErrNoRows) {
			return fault.New("version_conflict")
		}
		if err != nil {
			return err
		}
		if p.Revision.Revision < desired {
			return fault.New("version_conflict")
		}
		if _, err = tx.Exec(
			ctx,
			`DELETE FROM app.candidate_points WHERE owner_id=$1 AND build_id=$2 AND memory_id=ANY($3::uuid[])`,
			b.OwnerID,
			b.BaseID,
			p.ChangedIDs,
		); err != nil {
			return err
		}
		for _, point := range p.Items {
			if _, err = tx.Exec(
				ctx,
				`INSERT INTO app.candidate_points(owner_id,build_id,memory_id,location)VALUES($1,$2,$3,ST_SetSRID(ST_MakePoint($4,$5),4326))`,
				b.OwnerID,
				b.BaseID,
				point.ID,
				point.Longitude,
				point.Latitude,
			); err != nil {
				return err
			}
		}
		_, err = tx.Exec(
			ctx,
			`UPDATE app.owner_segments SET revision=$2,dirty=false,build_id=NULL,build_revision=0,build_after=NULL,lease_id=NULL,lease_until=NULL WHERE owner_id=$1`,
			b.OwnerID,
			p.Revision.Revision,
		)
		return err
	})
}
