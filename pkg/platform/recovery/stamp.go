package recovery

import (
	"context"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
)

// CurrentStamp is available only inside an authorized restore transaction after
// privacy replay. It is not a public/runtime capability and never opens a gate.
func CurrentStamp(ctx context.Context, tx pgx.Tx) (wire.Stamp, error) {
	var out wire.Stamp
	err := tx.QueryRow(ctx, `SELECT restore_id::text,restore_epoch::text,replay_digest,recovery_set_id::text,epoch
 FROM runtime.recovery_barrier WHERE singleton AND (phase='RESTORING' OR (phase='RELEASED' AND current_setting('memoryplanet.activation',true)='verify'
 AND NOT has_database_privilege(regexp_replace(current_user,'_owner$','_runtime'),current_database(),'CONNECT'))) AND replay_verified_at IS NOT NULL
 AND restore_id::text=current_setting('memoryplanet.restore_id',true)`).
		Scan(&out.RestoreID, &out.Epoch, &out.JournalDigest, &out.SnapshotID, &out.SnapshotEpoch)
	if err != nil {
		return out, err
	}
	if !out.Valid() {
		return out, ErrFence
	}
	return out, NoPendingPrivacy(ctx, tx)
}
