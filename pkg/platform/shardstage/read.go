package shardstage

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/shards"
)

// ReadClosedPrimary checks the placement and runtime fence in a read-only
// snapshot. Operators must keep all writers stopped through verification.
func ReadClosedPrimary(ctx context.Context, catalog *shards.Catalog, directory, id string, visit func(pgx.Tx, []int32) error) error {
	if _, ok := ctx.Deadline(); !ok {
		return errors.New("verification deadline required")
	}
	if catalog == nil || catalog.Version() != 1 {
		return errors.New("initial catalogue required")
	}
	var buckets []int32
	for i := range shards.BucketCount {
		route, _ := catalog.Bucket(i)
		if route.Generation != 1 {
			return errors.New("verification requires initial bucket generations")
		}
		if route.ShardID == id {
			buckets = append(buckets, int32(i))
		}
	}
	dsn, err := shards.EndpointDSN(catalog, directory, id)
	if err != nil {
		return err
	}
	conn, err := shards.OpenMigration(ctx, dsn, catalog.Service())
	if err != nil {
		return fmt.Errorf("cannot connect to %s primary %s", catalog.Service(), id)
	}
	defer closeConnection(ctx, conn)
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return errors.New("read-only target snapshot unavailable")
	}
	if err := settings(ctx, tx, catalog.Service()); err != nil {
		return err
	}
	if err := verifyClosedPlacement(ctx, tx, catalog.Epoch(), id, catalog.Service(), buckets, false); err != nil {
		return fmt.Errorf("%s primary %s: %w", catalog.Service(), id, err)
	}
	if err := visit(tx, buckets); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return errors.New("target snapshot did not complete")
	}
	return nil
}
