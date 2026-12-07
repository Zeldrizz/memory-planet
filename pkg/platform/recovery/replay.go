package recovery

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/database"
	"memoryplanet/platform/privacysink"
)

// ReplayEffect is implemented by the database owner. A verified envelope is
// applied with its receipt in one local transaction; retries cannot reapply it.
type ReplayEffect func(context.Context, pgx.Tx, privacysink.Verified, wire.Restriction) error

func CheckReceipts(ctx context.Context, tx pgx.Tx, manifest wire.Manifest) error {
	if err := manifest.Validate(); err != nil {
		return err
	}
	receipts := map[string]string{}
	for _, item := range manifest.Items {
		receipts[item.ID] = item.Reference
	}
	rows, err := tx.Query(ctx, `SELECT event_id::text,envelope_digest FROM app.privacy_replays`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var id, reference string
		if err = rows.Scan(&id, &reference); err != nil {
			rows.Close()
			return err
		}
		if receipts[id] != reference {
			rows.Close()
			return errors.New("journal lacks a replayed restriction")
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	var exists bool
	if err = tx.QueryRow(ctx, `SELECT to_regclass('app.privacy_intents') IS NOT NULL`).
		Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return nil
	}
	rows, err = tx.Query(
		ctx,
		`SELECT id::text,journal_reference,envelope_hash FROM app.privacy_intents WHERE state='DURABLE'`,
	)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var reference, hash *string
		if err = rows.Scan(&id, &reference, &hash); err != nil {
			return err
		}
		if reference == nil || hash == nil || *reference != *hash || receipts[id] != *reference {
			return errors.New("journal lacks an acknowledged restriction")
		}
	}
	return rows.Err()
}

// StartReplay validates previously durable acknowledgements before any effects.
// A later journal manifest can be replayed on the same closed target.
func StartReplay(
	ctx context.Context,
	db database.Beginner,
	target RestoreTarget,
	manifest wire.Manifest,
) error {
	return InRestoreTx(ctx, db, target, func(tx pgx.Tx) error {
		if err := CheckReceipts(ctx, tx, manifest); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE runtime.recovery_barrier SET replay_digest=$1,replay_count=$2,
   replay_verified_at=NULL WHERE singleton`, manifest.Digest, manifest.Count)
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
	manifest wire.Manifest,
) error {
	return InRestoreTx(ctx, db, target, func(tx pgx.Tx) error {
		if err := CheckReceipts(ctx, tx, manifest); err != nil {
			return err
		}
		if err := NoPendingPrivacy(ctx, tx); err != nil {
			return err
		}
		var count int64
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM app.privacy_replays`).Scan(&count); err != nil {
			return err
		}
		if count != int64(manifest.Count) {
			return errors.New("privacy replay incomplete")
		}
		tag, err := tx.Exec(ctx, `UPDATE runtime.recovery_barrier SET replay_verified_at=clock_timestamp()
   WHERE singleton AND replay_digest=$1 AND replay_count=$2`, manifest.Digest, manifest.Count)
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
