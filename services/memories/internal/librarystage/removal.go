package librarystage

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

var ErrPendingRemoval = errors.New("source has unfinished Memories attachment removal; capture a new source set after cleanup")

// A frozen copy must not omit the unfinished authorization to delete bytes.
// A new source set can be captured after the removal reaches a terminal state.
func checkPendingRemoval(ctx context.Context, tx pgx.Tx) error {
	var pending bool
	err := tx.QueryRow(ctx, `
SELECT EXISTS (
    SELECT FROM app.attachment_actions a
    CROSS JOIN app.runtime_control c
    WHERE c.singleton AND a.kind IN ('DETACH','CANCEL_UPLOAD')
      AND a.fence->>'recovery_epoch'=c.recovery_epoch::text
      AND coalesce(a.receipt->>'state','') NOT IN ('COMPLETE','OBSOLETE')
) OR EXISTS (
    SELECT FROM app.attachment_slots s WHERE s.state='PURGING'
)`).Scan(&pending)
	if err != nil {
		return errors.New("cannot inspect unfinished Memories removal")
	}
	if pending {
		return ErrPendingRemoval
	}
	return nil
}
