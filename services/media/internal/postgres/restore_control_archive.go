package postgres

import (
	"bytes"
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/archives"
)

// Archive permits count against the same global ledger while their local
// admissions move to the new epoch. The grant hash covers that epoch.
func rebindArchiveAdmissions(ctx context.Context, tx pgx.Tx, source, target string) error {
	var after *string
	for {
		rows, err := tx.Query(ctx, `SELECT id::text,owner_id::text,kind,generation,owner_generation,requested_bytes,grant_hash
FROM app.archive_admission_receipts
WHERE recovery_epoch=$1 AND ($2::uuid IS NULL OR id>$2) ORDER BY id LIMIT 128 FOR UPDATE`, source, after)
		if err != nil {
			return err
		}
		var batch pgx.Batch
		for rows.Next() {
			var q wire.ReservationRequest
			var hash []byte
			q.RecoveryEpoch = source
			if err = rows.Scan(&q.ID, &q.OwnerID, &q.Kind, &q.Generation, &q.OwnerGeneration, &q.Bytes, &hash); err != nil {
				rows.Close()
				return err
			}
			old := archiveGrantHash(q)
			if !bytes.Equal(old[:], hash) {
				rows.Close()
				return errors.New("restored archive admission hash differs")
			}
			q.RecoveryEpoch = target
			next := archiveGrantHash(q)
			batch.Queue(`UPDATE app.archive_admission_receipts SET recovery_epoch=$3,grant_hash=$4
WHERE id=$1 AND recovery_epoch=$2`, q.ID, source, target, next[:])
			id := q.ID
			after = &id
		}
		rows.Close()
		if err = rows.Err(); err != nil {
			return err
		}
		if batch.Len() == 0 {
			return nil
		}
		results := tx.SendBatch(ctx, &batch)
		for range batch.Len() {
			tag, err := results.Exec()
			if err != nil || tag.RowsAffected() != 1 {
				_ = results.Close()
				if err != nil {
					return err
				}
				return errors.New("archive admission changed during rebind")
			}
		}
		if err = results.Close(); err != nil {
			return err
		}
	}
}
