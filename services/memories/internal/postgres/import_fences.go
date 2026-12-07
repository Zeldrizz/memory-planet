package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

func (s *Store) lockImport(
	ctx context.Context,
	tx pgx.Tx,
	w wire.Workflow,
	status identity.AccountStatus,
	closing bool,
) error {
	if w.Kind != "IMPORT" {
		return fault.New("invalid_request")
	}
	if err := s.lockArchiveOwner(ctx, tx, w, status, closing); err != nil {
		return err
	}
	if _, err := tx.Exec(
		ctx,
		`INSERT INTO app.import_workflows(id,owner_id,generation,owner_generation,recovery_epoch,closed)
        VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING`,
		w.ID,
		w.OwnerID,
		w.Generation,
		w.OwnerGeneration,
		w.RecoveryEpoch,
		closing,
	); err != nil {
		return err
	}
	var current wire.Workflow
	var closed bool
	if err := tx.QueryRow(ctx, `SELECT id::text,owner_id::text,generation,owner_generation,recovery_epoch::text,closed
        FROM app.import_workflows WHERE id=$1 FOR UPDATE`, w.ID).
		Scan(&current.ID, &current.OwnerID, &current.Generation, &current.OwnerGeneration, &current.RecoveryEpoch, &closed); err != nil {
		return err
	}
	current.Kind = "IMPORT"
	if closing {
		if current.Generation > w.Generation {
			return fault.New("state_conflict")
		}
		current.Generation = w.Generation
	} else if closed {
		return fault.New("state_conflict")
	}
	if current != w {
		return fault.New("state_conflict")
	}
	if closing {
		_, err := tx.Exec(
			ctx,
			`UPDATE app.import_workflows SET closed=true,generation=$2 WHERE id=$1`,
			w.ID,
			w.Generation,
		)
		return err
	}
	return nil
}

// A terminal import never deletes a memory already exposed to its owner.
// Identifier-only receipts and the negative fence prevent accidental recreation.
func (s *Store) CloseImport(
	ctx context.Context,
	w wire.Workflow,
	status identity.AccountStatus,
) (wire.CloseReceipt, error) {
	out := wire.CloseReceipt{Workflow: w}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := s.lockImport(ctx, tx, w, status, true); err != nil {
			return err
		}
		out.Closed = true
		out.Complete = true
		return nil
	})
	return out, err
}
