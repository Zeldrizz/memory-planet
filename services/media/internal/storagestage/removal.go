package storagestage

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

var ErrPendingRemoval = errors.New("source has unfinished Media attachment removal; capture a new source set after cleanup")

// A partial purge can retain a cleanup authorization or an unconfirmed S3
// deletion. The ordinary storage projection cannot reconstruct those effects.
func checkPendingRemoval(ctx context.Context, tx pgx.Tx) error {
	var pending bool
	err := tx.QueryRow(ctx, `
SELECT EXISTS (
    SELECT FROM app.attachment_actions a
    WHERE a.action->>'kind' IN ('DETACH','CANCEL_UPLOAD') AND a.state='ACCEPTED'
) OR EXISTS (
    SELECT FROM app.physical_assets a WHERE a.state='PURGING'
) OR EXISTS (
    SELECT FROM app.economy_requests r
    JOIN app.blob_objects b ON b.id=r.original_blob_id
    LEFT JOIN app.privacy_intents p ON p.id=r.privacy_intent_id
    WHERE r.state IN ('PENDING','APPLYING') OR (r.state='APPLIED' AND (
        b.state<>'DELETED' OR b.accounted_bytes<>0
        OR (p.state='DURABLE' AND p.owner_id=r.owner_id AND p.envelope_hash=p.journal_reference) IS NOT TRUE
    ))
)`).Scan(&pending)
	if err != nil {
		return errors.New("cannot inspect unfinished Media removal")
	}
	if pending {
		return ErrPendingRemoval
	}
	return nil
}
