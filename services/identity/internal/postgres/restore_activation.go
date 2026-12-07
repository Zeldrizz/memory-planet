package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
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
	if err := verifyRestoredIdentityRuntime(ctx, tx, p.Stamp); err != nil {
		return err
	}
	actual, err := RestoreAccountProof(ctx, tx)
	if err != nil {
		return err
	}
	if actual != p.Accounts {
		return errors.New("identity final account proof differs")
	}
	return nil
}
