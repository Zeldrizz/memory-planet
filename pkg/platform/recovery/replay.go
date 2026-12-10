package recovery

import (
	"context"
	"errors"
	"math"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/database"
	"memoryplanet/platform/privacysink"
)

// ReplayEffect is implemented by the database owner. A verified envelope is
// applied with its receipt in one local transaction; retries cannot reapply it.
type ReplayEffect func(context.Context, pgx.Tx, privacysink.Verified, wire.Restriction) error

func CheckReceipts(ctx context.Context, tx pgx.Tx, manifest wire.ReceiptManifest) error {
	_, err := checkReceipts(ctx, tx, manifest)
	return err
}

func checkReceipts(ctx context.Context, tx pgx.Tx, manifest wire.ReceiptManifest) (uint64, error) {
	if err := manifest.Validate(); err != nil {
		return 0, err
	}
	if manifest.Summary().Count > math.MaxInt64 {
		return 0, errors.New("journal count exceeds database representation")
	}
	count, err := checkReplayedReceipts(ctx, tx, manifest)
	if err != nil {
		return 0, err
	}
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass('app.privacy_intents') IS NOT NULL`).Scan(&exists); err != nil {
		return 0, err
	}
	if exists {
		if err := checkAcknowledgedReceipts(ctx, tx, manifest); err != nil {
			return 0, err
		}
	}
	return count, nil
}

// A restore may cover years of receipts. Keyset batches keep each statement
// bounded and preserve the ordinary database timeout; no whole-table client
// map or long unbounded result stream is required.
func checkReplayedReceipts(ctx context.Context, tx pgx.Tx, manifest wire.ReceiptManifest) (uint64, error) {
	after := "00000000-0000-0000-0000-000000000000"
	var total uint64
	for {
		rows, err := tx.Query(ctx, `SELECT event_id::text,envelope_digest FROM app.privacy_replays
   WHERE event_id>$1::uuid ORDER BY event_id LIMIT $2`, after, wire.MaxManifestPage)
		if err != nil {
			return 0, err
		}
		count := 0
		for rows.Next() {
			var id, reference string
			if err := rows.Scan(&id, &reference); err != nil {
				rows.Close()
				return 0, err
			}
			expected, err := manifest.Reference(id)
			if err != nil || expected != reference {
				rows.Close()
				return 0, errors.New("journal lacks a replayed restriction")
			}
			after = id
			count++
			total++
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return 0, err
		}
		if count < wire.MaxManifestPage {
			break
		}
	}
	return total, nil
}

func checkAcknowledgedReceipts(ctx context.Context, tx pgx.Tx, manifest wire.ReceiptManifest) error {
	after := "00000000-0000-0000-0000-000000000000"
	for {
		// Read every state through the primary key. Filtering only DURABLE rows
		// could scan an unbounded pending range without a separate partial index.
		rows, err := tx.Query(ctx, `SELECT id::text,state,journal_reference,envelope_hash FROM app.privacy_intents
   WHERE id>$1::uuid ORDER BY id LIMIT $2`, after, wire.MaxManifestPage)
		if err != nil {
			return err
		}
		count := 0
		for rows.Next() {
			var id, state string
			var reference, hash *string
			if err := rows.Scan(&id, &state, &reference, &hash); err != nil {
				rows.Close()
				return err
			}
			if state == "DURABLE" {
				expected, err := manifest.Reference(id)
				if reference == nil || hash == nil || *reference != *hash || err != nil || expected != *reference {
					rows.Close()
					return errors.New("journal lacks an acknowledged restriction")
				}
			}
			after = id
			count++
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if count < wire.MaxManifestPage {
			break
		}
	}
	return nil
}

// StartReplay validates previously durable acknowledgements before any effects.
// A later journal manifest can be replayed on the same closed target.
func StartReplay(
	ctx context.Context,
	db database.Beginner,
	target RestoreTarget,
	manifest wire.ReceiptManifest,
) error {
	return InRestoreTx(ctx, db, target, func(tx pgx.Tx) error {
		if err := CheckReceipts(ctx, tx, manifest); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE runtime.recovery_barrier SET replay_digest=$1,replay_count=$2,
   replay_verified_at=NULL WHERE singleton`, manifest.Summary().Digest, int64(manifest.Summary().Count))
		return err
	})
}

func ReplayEvent(
	ctx context.Context,
	db database.Beginner,
	target RestoreTarget,
	event privacysink.Verified,
	effect ReplayEffect,
) error {
	restriction, err := event.Intent.Restriction(event.SchemaVersion)
	if err != nil {
		return err
	}
	if event.Receipt.ID != event.Intent.ID || len(event.Receipt.Reference) != 64 || effect == nil {
		return errors.New("invalid replay receipt")
	}
	return InRestoreTx(ctx, db, target, func(tx pgx.Tx) error {
		var started bool
		if err := tx.QueryRow(ctx, `SELECT replay_digest IS NOT NULL AND replay_verified_at IS NULL
   FROM runtime.recovery_barrier WHERE singleton`).Scan(&started); err != nil {
			return err
		}
		if !started {
			return ErrFence
		}
		var old string
		err := tx.QueryRow(ctx, `SELECT envelope_digest FROM app.privacy_replays WHERE event_id=$1`, event.Intent.ID).
			Scan(&old)
		if err == nil {
			if old != event.Receipt.Reference {
				return errors.New("replay receipt conflict")
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if err = effect(ctx, tx, event, restriction); err != nil {
			return err
		}
		var intents bool
		if err = tx.QueryRow(ctx, `SELECT to_regclass('app.privacy_intents') IS NOT NULL`).
			Scan(&intents); err != nil {
			return err
		}
		if intents {
			var mismatch bool
			if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.privacy_intents WHERE id=$1
    AND (envelope_hash<>$2 OR owner_id<>$3 OR action<>$4))`, event.Intent.ID, event.Receipt.Reference,
				event.Intent.OwnerID, event.Intent.Action).Scan(&mismatch); err != nil {
				return err
			}
			if mismatch {
				return errors.New("local privacy intent conflicts with journal")
			}
			if _, err = tx.Exec(ctx, `UPDATE app.privacy_intents SET state='DURABLE',journal_reference=$2,
    acknowledged_at=coalesce(acknowledged_at,now()) WHERE id=$1`, event.Intent.ID, event.Receipt.Reference); err != nil {
				return err
			}
		}
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.privacy_replays(event_id,envelope_digest) VALUES($1,$2)`,
			event.Intent.ID,
			event.Receipt.Reference,
		)
		return err
	})
}

// FinishReplay proves exact receipt coverage. This attestation is deliberately
// insufficient to open traffic: object, epoch and quota reconciliation follow.
func FinishReplay(
	ctx context.Context,
	db database.Beginner,
	target RestoreTarget,
	manifest wire.ReceiptManifest,
) error {
	return InRestoreTx(ctx, db, target, func(tx pgx.Tx) error {
		count, err := checkReceipts(ctx, tx, manifest)
		if err != nil {
			return err
		}
		if err := NoPendingPrivacy(ctx, tx); err != nil {
			return err
		}
		if count != manifest.Summary().Count {
			return errors.New("privacy replay incomplete")
		}
		tag, err := tx.Exec(ctx, `UPDATE runtime.recovery_barrier SET replay_verified_at=clock_timestamp()
   WHERE singleton AND replay_digest=$1 AND replay_count=$2`, manifest.Summary().Digest, int64(manifest.Summary().Count))
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return ErrFence
		}
		return nil
	})
}

// NoPendingPrivacy prevents an old verification timestamp from certifying a
// still-undelivered local restriction. Owners without producers have no intents.
func NoPendingPrivacy(ctx context.Context, tx pgx.Tx) error {
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass('app.privacy_intents') IS NOT NULL`).
		Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return nil
	}
	var pending bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.privacy_intents WHERE state='PENDING')`).
		Scan(&pending); err != nil {
		return err
	}
	if pending {
		return errors.New("pending privacy delivery must complete before replay verification")
	}
	return nil
}
