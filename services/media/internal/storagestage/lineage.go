package storagestage

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// Live rows must belong to this database's current epoch before they can be
// rebound. Retired and terminal records may still describe earlier epochs.
func verifyEpochs(ctx context.Context, tx pgx.Tx) error {
	var mismatch bool
	err := tx.QueryRow(ctx, `
SELECT c.recovery_epoch IS NULL OR EXISTS(
    SELECT FROM app.physical_assets a
    WHERE a.state NOT IN ('CANCELLED','PURGED') AND a.recovery_epoch IS DISTINCT FROM c.recovery_epoch
) OR EXISTS(
    SELECT FROM app.blob_objects b
    WHERE b.state IN ('RESERVED','AVAILABLE') AND b.recovery_epoch IS DISTINCT FROM c.recovery_epoch
) OR EXISTS(
    SELECT FROM app.archive_workflows w
    WHERE w.state<>'CLOSED' AND w.recovery_epoch IS DISTINCT FROM c.recovery_epoch
)
FROM app.runtime_control c WHERE c.singleton`).Scan(&mismatch)
	if err != nil {
		return errors.New("cannot verify Media epoch")
	}
	if mismatch {
		return errors.New("live Media rows belong to a different epoch")
	}
	return nil
}
