package recovery

import (
	"context"
	_ "embed"
	"errors"
	"regexp"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/database"
)

//go:embed restore.sql
var RestoreSchema string

//go:embed restore_history.sql
var RestoreHistorySchema string

// RestoreTarget binds operator writes to a new, closed database. DatabaseID is
// the immutable source identity from the authenticated backup manifest; the
// target receives its own identity only after successful reconciliation.
type RestoreTarget struct {
	ID             string `json:"restore_id"`
	Epoch          string `json:"restore_epoch"`
	Owner          string `json:"owner"`
	SourceDatabase string `json:"source_database"`
	TargetDatabase string `json:"target_database"`
	DatabaseID     string `json:"database_id"`
	Snapshot       Fence  `json:"snapshot"`
}

var databaseName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)

func validUUID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}

func (r RestoreTarget) Valid() bool {
	switch r.Owner {
	case "identity", "memories", "media", "archives", "discovery":
	default:
		return false
	}
	return validUUID(r.ID) && validUUID(r.Epoch) && validUUID(r.DatabaseID) && r.Snapshot.Valid() &&
		databaseName.MatchString(r.SourceDatabase) && databaseName.MatchString(r.TargetDatabase) &&
		r.SourceDatabase != r.TargetDatabase
}

func restoreFence(ctx context.Context, tx pgx.Tx, target RestoreTarget) error {
	if !target.Valid() {
		return ErrFence
	}
	var ok bool
	err := tx.QueryRow(ctx, `SELECT current_database()=$1 AND database_id=$2 AND phase IN ('FROZEN','RESTORING')
  AND recovery_set_id=$3 AND epoch=$4
  AND pg_has_role(session_user,$5,'MEMBER')
  AND NOT has_database_privilege($6,current_database(),'CONNECT')
  AND NOT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND usename=$6)
  FROM runtime.recovery_barrier WHERE singleton FOR UPDATE`, target.TargetDatabase, target.DatabaseID,
		target.Snapshot.SetID, target.Snapshot.Epoch, "mp_"+target.Owner+"_owner", "mp_"+target.Owner+"_runtime").
		Scan(&ok)
	if err != nil {
		return err
	}
	if !ok {
		return ErrFence
	}
	return nil
}

// PrepareRestore never releases the snapshot fence. A private restore setting
// is useful only to the migration owner, while runtime CONNECT remains revoked.
func PrepareRestore(ctx context.Context, db database.Beginner, target RestoreTarget) error {
	return database.InTx(ctx, db, func(tx pgx.Tx) error {
		if err := restoreFence(ctx, tx, target); err != nil {
			return err
		}
		var oldID, oldEpoch, source, destination *string
		var phase string
		var previous []byte
		if err := tx.QueryRow(ctx, `SELECT restore_id::text,restore_epoch::text,source_database,restore_database,phase
   FROM runtime.recovery_barrier WHERE singleton`).
			Scan(&oldID, &oldEpoch, &source, &destination, &phase); err != nil {
			return err
		}
		if phase == "RESTORING" {
			if oldID == nil || oldEpoch == nil || source == nil || destination == nil ||
				*oldID != target.ID ||
				*oldEpoch != target.Epoch ||
				*source != target.SourceDatabase ||
				*destination != target.TargetDatabase {
				return ErrFence
			}
			return nil
		}
		if phase != "FROZEN" {
			return ErrFence
		}
		if oldID != nil {
			// A new snapshot may originate from an already restored deployment.
			// It must name that deployment as its source, never another active attempt.
			if oldEpoch == nil || source == nil || destination == nil || !validUUID(*oldID) ||
				!validUUID(*oldEpoch) || *oldID == target.ID || *oldEpoch == target.Epoch ||
				*destination != target.SourceDatabase {
				return ErrFence
			}
			if err := tx.QueryRow(ctx, `SELECT to_jsonb(b) FROM runtime.recovery_barrier b WHERE singleton`).
				Scan(&previous); err != nil {
				return err
			}

		} else if oldEpoch != nil || source != nil || destination != nil {
			return ErrFence
		}

		_, err := tx.Exec(
			ctx,
			`UPDATE runtime.recovery_barrier SET phase='RESTORING',restore_id=$1,restore_epoch=$2,
   source_database=$3,restore_database=$4,restore_started_at=clock_timestamp(),
   replay_digest=NULL,replay_count=NULL,replay_verified_at=NULL WHERE singleton`,
			target.ID,
			target.Epoch,
			target.SourceDatabase,
			target.TargetDatabase,
		)
		if err != nil || len(previous) == 0 {
			return err
		}
		// The history table keeps the same write guard as domain tables. Enter
		// the new closed capability before recording the old snapshot; both
		// changes commit atomically, and the capability is transaction-local.
		if _, err = tx.Exec(
			ctx,
			`SELECT set_config('memoryplanet.restore_id',$1,true)`,
			target.ID,
		); err != nil {
			return err
		}
		_, err = tx.Exec(
			ctx,
			`INSERT INTO runtime.restore_history(restore_id,barrier_snapshot) VALUES($1,$2)`,
			*oldID,
			previous,
		)

		return err
	})
}

// InRestoreTx serializes local operator steps with the persisted restore ID.
// The capability is transaction-local and cannot leak through a pooled session.
// Business effects remain callbacks in the owning service, never in platform.
func InRestoreTx(
	ctx context.Context,
	db database.Beginner,
	target RestoreTarget,
	apply func(pgx.Tx) error,
) error {
	return database.InTx(ctx, db, func(tx pgx.Tx) error {
		if err := restoreFence(ctx, tx, target); err != nil {
			return err
		}
		var ok bool
		if err := tx.QueryRow(ctx, `SELECT phase='RESTORING' AND restore_id=$1 AND restore_epoch=$2 AND source_database=$3
   AND restore_database=$4 FROM runtime.recovery_barrier WHERE singleton`, target.ID, target.Epoch,
			target.SourceDatabase, target.TargetDatabase).
			Scan(&ok); err != nil {
			return err
		}
		if !ok {
			return ErrFence
		}
		if _, err := tx.Exec(
			ctx,
			`SELECT set_config('memoryplanet.restore_id',$1,true)`,
			target.ID,
		); err != nil {
			return err
		}
		if apply == nil {
			return errors.New("restore callback missing")
		}
		return apply(tx)
	})
}
