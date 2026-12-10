package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

// RebindRestoreReplication chooses the copy lineage for the restored region.
// It changes one pointer and starts a fresh seed cursor. The old copy receipts
// stay associated with their original object versions and source epoch.
func RebindRestoreReplication(ctx context.Context, tx pgx.Tx, p wire.ActivationPlan) error {
	if p.Layout == nil || !p.Layout.Successor.ValidSuccessor(p.Storage, p.Stamp.Epoch) {
		return errors.New("independent successor replica required")
	}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return err
	}
	if stamp != p.Stamp {
		return errors.New("replica promotion restore stamp differs")
	}
	next := p.Layout.Successor
	var previous *string
	var phase string
	err = tx.QueryRow(ctx, `SELECT s.successor_replica_id::text,b.phase
FROM app.restore_storage s CROSS JOIN runtime.recovery_barrier b
WHERE s.restore_id=$1 AND s.replica_id=$2 AND s.source_bucket=$3 AND s.target_bucket=$4
  AND s.replica_manifest_sha256=$5 AND s.journal_digest=$6
  AND s.verified_at IS NOT NULL AND s.transfers_reconciled_at IS NOT NULL
  AND s.singleton AND b.singleton FOR UPDATE OF s`, stamp.RestoreID, p.Storage.ReplicaID,
		p.Storage.SourceBucket, p.Storage.TargetBucket, p.Layout.ManifestSHA256, stamp.JournalDigest).
		Scan(&previous, &phase)
	if err != nil {
		return err
	}
	if previous != nil {
		if *previous != next.ID {
			return errors.New("restored copy lineage is immutable")
		}
		return verifyReplicaSuccessor(ctx, tx, next)
	}
	if phase != "RESTORING" {
		return errors.New("replica rebind requires the closed restore phase")
	}
	var oldReady bool
	err = tx.QueryRow(ctx, `SELECT t.replica_id=$1 AND t.recovery_epoch=$2 AND t.source_bucket=$3
    AND t.target_bucket=$4 AND t.phase='READY' AND q.complete
FROM app.object_replication_target t JOIN app.object_replication_progress q USING(replica_id)
WHERE t.singleton FOR UPDATE OF t`, p.Storage.ReplicaID, p.Layout.SourceEpoch, p.Storage.SourceBucket, p.Storage.TargetBucket).
		Scan(&oldReady)
	if err != nil {
		return err
	}
	if !oldReady {
		return errors.New("previous replica lineage does not match the restored copy")
	}
	if _, err = tx.Exec(ctx, `INSERT INTO app.object_replication_lineages(replica_id,recovery_epoch,source_bucket,target_bucket)
VALUES($1,$2,$3,$4)`, next.ID, next.Epoch, next.SourceBucket, next.Bucket); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO app.object_replication_progress(replica_id) VALUES($1)`, next.ID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE app.object_replication_target
SET replica_id=$1,recovery_epoch=$2,source_bucket=$3,target_bucket=$4,created_at=clock_timestamp()
WHERE singleton`, next.ID, next.Epoch, next.SourceBucket, next.Bucket); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE app.restore_storage SET successor_replica_id=$2 WHERE restore_id=$1`,
		stamp.RestoreID, next.ID); err != nil {
		return err
	}
	return verifyReplicaSuccessor(ctx, tx, next)
}

func verifyReplicaSuccessor(ctx context.Context, tx pgx.Tx, target wire.ReplicationTarget) error {
	if err := targetMatches(ctx, tx, target); err != nil {
		return err
	}
	var cursor bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.object_replication_progress WHERE replica_id=$1)`,
		target.ID).Scan(&cursor); err != nil {
		return err
	}
	if !cursor {
		return errors.New("successor replica seed is missing")
	}
	return nil
}
