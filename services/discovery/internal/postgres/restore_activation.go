package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restoreaccounts"
)

// VerifyRecoveryActivation validates current owner state before every pre-open vote.
func VerifyRecoveryActivation(ctx context.Context, tx pgx.Tx, p wire.ActivationPlan) error {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return err
	}
	if stamp != p.Stamp {
		return errors.New("activation stamp differs")
	}
	if _, err := restoreaccounts.Proof(ctx, tx, VerifyRestoreAccounts, &p.Accounts); err != nil {
		return err
	}
	var stored wire.ProjectionProof
	if err := tx.QueryRow(ctx, `SELECT proof FROM app.restore_projection WHERE restore_id=$1 AND verified_at IS NOT NULL`, p.Stamp.RestoreID).
		Scan(&stored); err != nil {
		return err
	}
	if stored != p.Projection {
		return errors.New("discovery final source agreement differs")
	}
	_, err = RestoreProjectionProof(ctx, tx, &p.Projection)
	return err
}
