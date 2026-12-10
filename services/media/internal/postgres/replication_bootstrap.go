package postgres

import (
	"context"
	"errors"

	"memoryplanet/media/internal/replication"
	"memoryplanet/platform/shards"
)

// InitializeReplication runs only with the explicit migration catalogue. READY
// follows a complete preparation pass. A retry retains all progress and jobs;
// no command can reinterpret an existing target as another bucket or epoch.
func InitializeReplication(ctx context.Context, catalog *shards.Catalog, directory string, target replication.Target) error {
	if !target.Valid() || catalog == nil || catalog.Service() != "media" || catalog.Epoch() != target.Epoch {
		return replication.ErrChanged
	}
	endpoints := catalog.Endpoints()
	if len(endpoints) == 0 {
		return replication.ErrChanged
	}
	for _, phase := range []string{"PREPARED", "READY"} {
		for _, endpoint := range endpoints {
			dsn, err := shards.EndpointDSN(catalog, directory, endpoint.ID)
			if err != nil {
				return err
			}
			if err = prepareReplicaTarget(ctx, dsn, endpoint.ID, target, phase); err != nil {
				return err
			}
		}
	}
	return nil
}

func prepareReplicaTarget(ctx context.Context, dsn, shardID string, target replication.Target, phase string) error {
	conn, err := shards.OpenMigration(ctx, dsn, "media")
	if err != nil {
		return err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if _, err = tx.Exec(ctx, `SET LOCAL ROLE mp_media_owner`); err != nil {
		return err
	}
	var initialized bool
	if err = tx.QueryRow(ctx, `SELECT NOT pg_is_in_recovery() AND i.service='media' AND i.shard_id=$1 AND i.recovery_epoch=$2
  AND c.recovery_epoch=$2 AND NOT c.restore_required AND b.phase NOT IN ('FROZEN','RESTORING')
  FROM runtime.shard_identity i CROSS JOIN app.runtime_control c CROSS JOIN runtime.recovery_barrier b
  WHERE i.singleton AND c.singleton AND b.singleton FOR SHARE OF i,c,b`, shardID, target.Epoch).Scan(&initialized); err != nil {
		return err
	}
	if !initialized {
		return replication.ErrChanged
	}
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('memoryplanet/replication-target',0))`); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO app.object_replication_lineages(replica_id,recovery_epoch,source_bucket,target_bucket)
   VALUES($1,$2,$3,$4) ON CONFLICT(replica_id) DO NOTHING`, target.ID, target.Epoch, target.SourceBucket, target.Bucket); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO app.object_replication_target(singleton,replica_id,recovery_epoch,source_bucket,target_bucket,phase)
   VALUES(true,$1,$2,$3,$4,'PREPARED') ON CONFLICT(singleton) DO NOTHING`, target.ID, target.Epoch, target.SourceBucket, target.Bucket); err != nil {
		return err
	}
	var same bool
	if err = tx.QueryRow(ctx, `SELECT replica_id=$1 AND recovery_epoch=$2 AND source_bucket=$3 AND target_bucket=$4 FROM app.object_replication_target WHERE singleton FOR UPDATE`, target.ID, target.Epoch, target.SourceBucket, target.Bucket).Scan(&same); err != nil {
		return err
	}
	if !same {
		return errors.New("existing object replication target differs; explicit new recovery plan required")
	}
	if _, err = tx.Exec(ctx, `INSERT INTO app.object_replication_progress(replica_id) VALUES($1) ON CONFLICT DO NOTHING`, target.ID); err != nil {
		return err
	}
	if phase == "READY" {
		if _, err = tx.Exec(ctx, `UPDATE app.object_replication_target SET phase='READY' WHERE singleton`); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}
