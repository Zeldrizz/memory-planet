package postgres

import (
	"context"
	"errors"
	"math"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/recoveryset"
)

// AdoptRestoreReplica uses file versions whose bytes were read back before the
// disaster. Import, evidence verification and remapping commit together; the
// recovered service is still closed. No upload or write admission is performed.
func AdoptRestoreReplica(ctx context.Context, tx pgx.Tx, target wire.StorageTarget, verified recoveryset.Verified, directory string) error {
	if target.ReplicaID == "" || !target.Valid() {
		return errors.New("warm replica storage target required")
	}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return err
	}
	binding := verified.MediaBinding()
	if binding.SetID != stamp.SnapshotID || binding.TargetEpoch != stamp.Epoch ||
		binding.BarrierEpoch != 0 && binding.BarrierEpoch != stamp.SnapshotEpoch ||
		binding.SourceBucket != target.SourceBucket || binding.ReplicaBucket != target.TargetBucket ||
		binding.ReplicaID != target.ReplicaID || binding.Digest == "" {
		return errors.New("signed recovery set differs from Media restore target")
	}
	if err = PlanRestoreObjects(ctx, tx, target); err != nil {
		return err
	}
	var previous *string
	if err = tx.QueryRow(ctx, `SELECT replica_manifest_sha256 FROM app.restore_storage WHERE restore_id=$1 FOR UPDATE`, target.RestoreID).Scan(&previous); err != nil {
		return err
	}
	if previous != nil {
		if *previous != binding.Digest {
			return errors.New("verified replica manifest changed")
		}
		// A repeated execution after a lost commit response must not apply
		// the old key mapping again after other offline restore steps ran.
		return nil
	}
	shard := recoveryset.Shard{Service: "media"}
	var matches bool
	if err = tx.QueryRow(ctx, `SELECT s.shard_id,b.database_id::text,
    s.recovery_epoch=$1 AND t.recovery_epoch=$1 AND t.replica_id=$2
    AND t.source_bucket=$3 AND t.target_bucket=$4 AND t.phase='READY' AND p.complete
FROM runtime.shard_identity s CROSS JOIN runtime.recovery_barrier b
CROSS JOIN app.object_replication_target t JOIN app.object_replication_progress p ON p.replica_id=t.replica_id
WHERE s.singleton AND s.service='media' AND b.singleton AND t.singleton`,
		binding.SourceEpoch, binding.ReplicaID, binding.SourceBucket, binding.ReplicaBucket).
		Scan(&shard.ID, &shard.DatabaseID, &matches); err != nil {
		return err
	}
	if !matches {
		return errors.New("restored primary differs from the signed source")
	}
	if err = stageReplicaInventory(ctx, tx, target, verified, directory, shard); err != nil {
		return err
	}
	var differs bool
	if err = tx.QueryRow(ctx, `SELECT
    EXISTS(SELECT 1 FROM app.restore_objects r
      LEFT JOIN pg_temp.restore_replica_inventory i ON i.blob_id=r.blob_id
      LEFT JOIN app.object_replication_jobs j ON j.blob_id=r.blob_id AND j.replica_id=$2
      WHERE r.restore_id=$1 AND (
        r.write_claimed_at IS NOT NULL OR r.verified_at IS NOT NULL
        OR i.blob_id IS NULL OR i.bytes<>r.bytes OR i.sha256<>r.sha256
        OR j.state IS DISTINCT FROM 'COPIED' OR j.copied_at IS NULL
        OR j.replica_id IS DISTINCT FROM $2::uuid OR j.recovery_epoch IS DISTINCT FROM $3::uuid
        OR j.version_id IS DISTINCT FROM i.version_id OR j.object_key IS DISTINCT FROM r.source_key
        OR j.bytes IS DISTINCT FROM r.bytes OR j.sha256 IS DISTINCT FROM r.sha256))
    OR EXISTS(SELECT 1 FROM pg_temp.restore_replica_inventory i
      LEFT JOIN app.blob_objects b ON b.id=i.blob_id WHERE b.id IS NULL
        OR b.actual_bytes IS DISTINCT FROM i.bytes OR b.sha256 IS DISTINCT FROM i.sha256)`,
		target.RestoreID, binding.ReplicaID, binding.SourceEpoch).Scan(&differs); err != nil {
		return err
	}
	if differs {
		return errors.New("replica versions do not cover the restored primary")
	}
	if _, err = tx.Exec(ctx, `UPDATE app.restore_objects r SET target_key=i.target_key,
    replica_pinned=true,verified_at=now()
FROM pg_temp.restore_replica_inventory i WHERE r.restore_id=$1 AND r.blob_id=i.blob_id`, target.RestoreID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE app.restore_storage SET replica_manifest_sha256=$2 WHERE restore_id=$1`,
		target.RestoreID, binding.Digest); err != nil {
		return err
	}
	return CompleteRestoreObjects(ctx, tx, target)
}

func stageReplicaInventory(ctx context.Context, tx pgx.Tx, target wire.StorageTarget, verified recoveryset.Verified, directory string, shard recoveryset.Shard) error {
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE restore_replica_inventory (
    blob_id uuid PRIMARY KEY,
    version_id text NOT NULL,
    target_key text NOT NULL,
    bytes bigint NOT NULL,
    sha256 text NOT NULL
) ON COMMIT DROP`); err != nil {
		return err
	}
	columns := []string{"blob_id", "version_id", "target_key", "bytes", "sha256"}
	batch := make([][]any, 0, 512)
	write := func() error {
		if len(batch) == 0 {
			return nil
		}
		_, err := tx.CopyFrom(ctx, pgx.Identifier{"pg_temp", "restore_replica_inventory"}, columns, pgx.CopyFromRows(batch))
		clear(batch)
		batch = batch[:0]
		return err
	}
	err := verified.WalkMedia(ctx, directory, shard, func(row recoveryset.MediaObject) error {
		key, ok := target.ReplicaKey(row.BlobID, row.VersionID)
		if !ok || row.Bytes > math.MaxInt64 {
			return errors.New("invalid warm object address or size")
		}
		batch = append(batch, []any{row.BlobID, row.VersionID, key, int64(row.Bytes), row.SHA256})
		if len(batch) == cap(batch) {
			return write()
		}
		return nil
	})
	if err != nil {
		return err
	}
	return write()
}
