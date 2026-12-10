package postgres

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

func CloseRestoreWrites(ctx context.Context, tx pgx.Tx, target wire.StorageTarget) (wire.WriteCut, error) {
	var out wire.WriteCut
	if err := restoreStorageFence(ctx, tx, target); err != nil {
		return out, err
	}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	var old *wire.WriteCut
	var complete bool
	err = tx.QueryRow(ctx, `SELECT write_cut,verified_at IS NOT NULL AND NOT EXISTS(SELECT 1 FROM app.restore_objects WHERE restore_id=$1 AND verified_at IS NULL)
 FROM app.restore_storage WHERE restore_id=$1 AND source_bucket=$2 AND target_bucket=$3 AND journal_digest=$4 AND coalesce(replica_id::text,'')=$5 FOR UPDATE`, target.RestoreID, target.SourceBucket, target.TargetBucket, stamp.JournalDigest, target.ReplicaID).
		Scan(&old, &complete)
	if err != nil {
		return out, err
	}
	if !complete {
		return out, errors.New("copy incomplete before write cut")
	}
	if old != nil {
		if !old.Valid() || old.Stamp != stamp || old.Storage != target {
			return out, errors.New("write cut changed")
		}
		return *old, nil
	}
	out = wire.WriteCut{Stamp: stamp, Storage: target, ID: uuid.NewString()}
	if err = tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&out.ClosedAt); err != nil {
		return out, err
	}
	out.ClosedAt = out.ClosedAt.UTC()
	_, err = tx.Exec(
		ctx,
		`UPDATE app.restore_storage SET write_cut=$2 WHERE restore_id=$1`,
		target.RestoreID,
		out,
	)
	return out, err
}

func AcknowledgeRestoreQuiescence(
	ctx context.Context,
	tx pgx.Tx,
	target wire.StorageTarget,
	q wire.WriteQuiescence,
) error {
	if !q.Valid() || q.Cut.Storage != target {
		return errors.New("invalid storage quiescence")
	}
	cut, err := CloseRestoreWrites(ctx, tx, target)
	if err != nil {
		return err
	}
	if cut != q.Cut {
		return errors.New("storage quiescence names another write cut")
	}
	var original *wire.WriteQuiescence
	if err = tx.QueryRow(ctx, `SELECT write_quiescence FROM app.restore_storage WHERE restore_id=$1`, target.RestoreID).
		Scan(&original); err != nil {
		return err
	}
	if original != nil {
		if *original != q {
			return errors.New("storage quiescence changed")
		}
		return nil
	}
	var future bool
	if err = tx.QueryRow(ctx, `SELECT $1::timestamptz>clock_timestamp()`, q.RestartedAt).
		Scan(&future); err != nil {
		return err
	}
	if future {
		return errors.New("storage quiescence is in the future")
	}
	_, err = tx.Exec(
		ctx,
		`UPDATE app.restore_storage SET write_quiescence=$2 WHERE restore_id=$1`,
		target.RestoreID,
		q,
	)
	return err
}

func requireRestoreWritesOpen(ctx context.Context, tx pgx.Tx, target wire.StorageTarget) error {
	if target.ReplicaID != "" {
		return errors.New("prepositioned replica versions do not admit restore writes")
	}
	var closed bool
	if err := tx.QueryRow(ctx, `SELECT write_cut IS NOT NULL FROM app.restore_storage WHERE restore_id=$1`, target.RestoreID).
		Scan(&closed); err != nil {
		return err
	}
	if closed {
		return errors.New("restore copy admissions permanently closed")
	}
	return nil
}

func restoreQuiescenceFence(ctx context.Context, tx pgx.Tx, target wire.StorageTarget) error {
	cut, err := CloseRestoreWrites(ctx, tx, target)
	if err != nil {
		return err
	}
	var q wire.WriteQuiescence
	if err = tx.QueryRow(ctx, `SELECT write_quiescence FROM app.restore_storage WHERE restore_id=$1 AND write_quiescence IS NOT NULL`, target.RestoreID).
		Scan(&q); err != nil {
		return err
	}
	if !q.Valid() || q.Cut != cut {
		return errors.New("storage writer quiescence required")
	}
	return nil
}
