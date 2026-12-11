package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"memoryplanet/platform/shards"
)

// RuntimeGuard is installed on the actual Media router, covering API, jobs,
// technical scans and outbox roots. It does not activate or repair any feature.
func RuntimeGuard(catalog *shards.Catalog) (shards.TransactionGuard, error) {
	if catalog == nil || catalog.Service() != "media" || catalog.ControlShard() == "" {
		return nil, errors.New("Media runtime requires an explicit control catalogue")
	}
	digest := catalog.ControlCommitment()
	return func(ctx context.Context, tx pgx.Tx, route shards.Route) error {
		_, err := tx.Exec(ctx, `SELECT app.require_media_runtime($1,$2,$3,$4,$5)`, route.ShardID, catalog.ControlShard(), catalog.Epoch(), catalog.Version(), digest[:])
		return err
	}, nil
}
