package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

// Workflows have already been classified, cleaned and rebound by their owners.
// Only after checking that inventory can Archives accept the new runtime epoch.
func ReconcileRestoreRuntime(ctx context.Context, tx pgx.Tx) (wire.RuntimeResult, error) {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	out := wire.RuntimeResult{Owner: "archives", Stamp: stamp}
	if err != nil {
		return out, err
	}
	if _, err = VerifyRestoredArchiveGraph(ctx, tx, nil); err != nil {
		return out, err
	}
	if _, err = tx.Exec(
		ctx,
		`UPDATE app.runtime_control SET restore_required=true,recovery_epoch=$1 WHERE singleton`,
		stamp.Epoch,
	); err != nil {
		return out, err
	}
	out.Reconciled = true
	return out, nil
}
