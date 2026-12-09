package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/archives"
	"memoryplanet/platform/fault"
)

// A source that failed before account provisioning still needs a permanent
// owner-local close fence. It cannot depend on a foreign-key parent appearing.
func archiveAbsence(ctx context.Context, tx pgx.Tx, w wire.Workflow, closing bool) (bool, error) {
	var stored wire.Workflow
	err := tx.QueryRow(ctx, `SELECT id::text,owner_id::text,kind,generation,owner_generation,recovery_epoch::text
        FROM app.archive_absence_fences WHERE id=$1`, w.ID).
		Scan(&stored.ID, &stored.OwnerID, &stored.Kind, &stored.Generation, &stored.OwnerGeneration, &stored.RecoveryEpoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !closing || !sameArchive(stored, w) || w.Generation < stored.Generation {
		return false, fault.New("state_conflict")
	}
	return true, nil
}

func recordArchiveAbsence(ctx context.Context, tx pgx.Tx, w wire.Workflow) error {
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.archive_workflows WHERE id=$1)`, w.ID).Scan(&exists); err != nil {
		return err
	}
	if exists {
		return fault.New("dependency_unavailable")
	}
	if _, err := tx.Exec(ctx, `INSERT INTO app.archive_absence_fences(id,owner_id,kind,generation,owner_generation,recovery_epoch)
        VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(id) DO NOTHING`, w.ID, w.OwnerID, w.Kind, w.Generation, w.OwnerGeneration, w.RecoveryEpoch); err != nil {
		return err
	}
	_, err := archiveAbsence(ctx, tx, w, true)
	return err
}
