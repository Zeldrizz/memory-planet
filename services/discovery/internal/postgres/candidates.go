package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/discovery"
)

func (s *Store) Candidates(ctx context.Context, q wire.CandidateQuery) (wire.Candidates, error) {
	out := wire.Candidates{Revision: q.Revision, IDs: []string{}}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var build string
		err := tx.QueryRow(ctx, `SELECT current_build::text FROM app.owner_segments WHERE owner_id=$1
   AND generation=$2 AND revision=$3 AND desired_revision<=$3 AND NOT tombstoned AND current_build IS NOT NULL FOR SHARE`, q.OwnerID, q.Generation, q.Revision.Revision).Scan(&build)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		b := q.Bounds
		rows, err := tx.Query(
			ctx,
			`SELECT memory_id::text FROM app.candidate_points WHERE owner_id=$1 AND build_id=$2
   AND CASE WHEN $3::double precision<=$4::double precision THEN location && ST_MakeEnvelope($3,$5,$4,$6,4326)
    ELSE location && ST_MakeEnvelope($3,$5,180,$6,4326) OR location && ST_MakeEnvelope(-180,$5,$4,$6,4326) END
   ORDER BY memory_id LIMIT $7`,
			q.OwnerID,
			build,
			b.West,
			b.East,
			b.South,
			b.North,
			wire.CandidateLimit+1,
		)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id string
			if err = rows.Scan(&id); err != nil {
				return err
			}
			out.IDs = append(out.IDs, id)
		}
		if err = rows.Err(); err != nil {
			return err
		}
		if len(out.IDs) > wire.CandidateLimit {
			out.IDs = []string{}
			return nil
		}
		out.Complete = true
		return nil
	})
	return out, err
}
