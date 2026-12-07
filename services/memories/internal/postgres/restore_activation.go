package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restoreaccounts"
	"memoryplanet/platform/restoreeconomy"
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
	if err := verifyRuntimeDependencies(ctx, tx, p.Stamp); err != nil {
		return err
	}
	if err := verifyRestoredRuntime(ctx, tx, p.Stamp); err != nil {
		return err
	}
	if _, err := restoreaccounts.Proof(ctx, tx, VerifyRestoreAccounts, &p.Accounts); err != nil {
		return err
	}
	if _, err := restoreeconomy.Proof(ctx, tx, VerifyRestoreEconomy, &p.Economy); err != nil {
		return err
	}
	if _, err := VerifyRestoredPurgeGraph(ctx, tx, &p.Attachments); err != nil {
		return err
	}
	if _, err := VerifyRestoredArchiveGraph(ctx, tx, &p.Archives); err != nil {
		return err
	}
	actual, err := RestoreProjectionProof(ctx, tx)
	if err != nil {
		return err
	}
	if actual != p.Projection {
		return errors.New("memories final projection differs")
	}
	return nil
}
