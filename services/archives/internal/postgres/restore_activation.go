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
	var closed bool
	if err := tx.QueryRow(ctx, `SELECT restore_required AND recovery_epoch=$1 FROM app.runtime_control WHERE singleton`, p.Stamp.Epoch).
		Scan(&closed); err != nil {
		return err
	}
	if !closed {
		return errors.New("archives runtime recovery fence missing")
	}
	_, err = VerifyRestoredArchiveGraph(ctx, tx, &p.Archives)
	return err
}
