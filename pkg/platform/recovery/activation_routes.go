package recovery

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
)

func activationPrimary(ctx context.Context, tx pgx.Tx, target RestoreTarget, layout *wire.ActivationLayout, lock string) (wire.ActivationShard, string, error) {
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass('runtime.shard_identity') IS NOT NULL`).Scan(&exists); err != nil {
		return wire.ActivationShard{}, "", err
	}
	var service, shard, epoch string
	if exists {
		err := tx.QueryRow(ctx, `SELECT service,shard_id,recovery_epoch::text
FROM runtime.shard_identity WHERE singleton`+lock).Scan(&service, &shard, &epoch)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return wire.ActivationShard{}, "", err
		}
	}
	if layout == nil {
		if shard != "" {
			return wire.ActivationShard{}, "", errors.New("sharded database requires a physical activation layout")
		}
		return wire.ActivationShard{}, "", nil
	}
	p, ok := layout.Primaries[service+"/"+shard]
	if !ok || service != target.Owner || p.SourceDatabaseID != target.DatabaseID {
		return wire.ActivationShard{}, "", ErrFence
	}
	return p, epoch, nil
}

func verifyActivationRoutes(ctx context.Context, tx pgx.Tx, primary wire.ActivationShard, sourceEpoch, lock string) error {
	rows, err := tx.Query(ctx, `SELECT bucket,generation FROM runtime.bucket_routes
WHERE shard_id=$1 AND recovery_epoch=$2 AND state='ACTIVE' ORDER BY bucket`+lock, primary.Shard, sourceEpoch)
	if err != nil {
		return err
	}
	defer rows.Close()
	index, next := 0, primary.Buckets[0].First
	for rows.Next() {
		var bucket int
		var generation int64
		if err = rows.Scan(&bucket, &generation); err != nil {
			return err
		}
		if index == len(primary.Buckets) || next != bucket || primary.Buckets[index].Generation != generation {
			return errors.New("restored database routes differ from the activation plan")
		}
		next++
		if bucket == primary.Buckets[index].Last {
			index++
			if index < len(primary.Buckets) {
				next = primary.Buckets[index].First
			}
		}
	}
	if err = rows.Err(); err != nil {
		return err
	}
	var complete bool
	if err = tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM runtime.bucket_routes
  WHERE shard_id<>$1 OR recovery_epoch<>$2 OR state<>'ACTIVE')
  AND NOT EXISTS(SELECT 1 FROM pg_prepared_xacts WHERE database=current_database())`, primary.Shard, sourceEpoch).
		Scan(&complete); err != nil {
		return err
	}
	if !complete || index != len(primary.Buckets) {
		return errors.New("restored routes or prepared transactions require reconciliation")
	}
	return nil
}

func enableActivationRoutes(ctx context.Context, tx pgx.Tx, primary wire.ActivationShard, source, destination string) error {
	if _, err := tx.Exec(ctx, `UPDATE runtime.bucket_routes SET recovery_epoch=$3
WHERE shard_id=$1 AND recovery_epoch=$2`, primary.Shard, source, destination); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE runtime.shard_identity SET recovery_epoch=$3
WHERE singleton AND shard_id=$1 AND recovery_epoch=$2`, primary.Shard, source, destination)
	if err == nil && tag.RowsAffected() != 1 {
		return ErrFence
	}
	return err
}
