// Package recovery implements per-database operator fencing. A freeze receipt
// proves SQL quiescence only; the coordinator must separately drain processes
// and external byte writers before declaring a recovery set FROZEN.
package recovery

import (
	"context"
	_ "embed"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/database"
)

//go:embed schema.sql
var Schema string

var ErrFence = errors.New("recovery fence mismatch")
var ErrClosed = errors.New("recovery barrier is closed")

type Fence struct {
	SetID string `json:"recovery_set_id"`
	Epoch int64  `json:"epoch"`
}

func (f Fence) Valid() bool {
	id, err := uuid.Parse(f.SetID)
	return err == nil && id != uuid.Nil && id.String() == f.SetID && f.Epoch > 0
}

type Status struct {
	DatabaseID string     `json:"database_id"`
	Epoch      int64      `json:"epoch"`
	SetID      string     `json:"recovery_set_id"`
	Phase      string     `json:"phase"`
	AcceptedAt *time.Time `json:"accepted_at,omitempty"`
	ReleasedAt *time.Time `json:"released_at,omitempty"`
}

const statusSQL = `SELECT database_id::text,epoch,coalesce(recovery_set_id::text,''),
    phase,accepted_at,released_at FROM runtime.recovery_barrier WHERE singleton`

type Queryer interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func Read(ctx context.Context, db Queryer) (Status, error) {
	return read(ctx, db, "")
}

func read(ctx context.Context, db Queryer, lock string) (Status, error) {
	var out Status
	err := db.QueryRow(ctx, statusSQL+lock).Scan(&out.DatabaseID, &out.Epoch,
		&out.SetID, &out.Phase, &out.AcceptedAt, &out.ReleasedAt)
	return out, err
}

// Change uses a dedicated operator/migration login. Runtime credentials have
// no mutation privilege on the fence. There is intentionally no TTL unfreeze.
func Change(ctx context.Context, db database.Beginner, f Fence, freeze bool) (Status, error) {
	return change(ctx, db, f, freeze, "")
}

// ChangeExpected binds the mutation to the physical database identity retained
// outside the cluster. A rebound endpoint cannot freeze or release another DB.
func ChangeExpected(ctx context.Context, db database.Beginner, f Fence, freeze bool, databaseID string) (Status, error) {
	if !validUUID(databaseID) {
		return Status{}, ErrFence
	}
	return change(ctx, db, f, freeze, databaseID)
}

func change(ctx context.Context, db database.Beginner, f Fence, freeze bool, databaseID string) (Status, error) {
	var out Status
	if !f.Valid() {
		return out, ErrFence
	}
	err := database.InTx(ctx, db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout='3s'`); err != nil {
			return err
		}
		old, err := read(ctx, tx, " FOR UPDATE")
		if err != nil {
			return err
		}
		if old.Phase == "RESTORING" || databaseID != "" && old.DatabaseID != databaseID {
			return ErrFence
		}
		same := old.SetID == f.SetID && old.Epoch == f.Epoch
		if freeze {
			if same && old.Phase == "FROZEN" {
				out = old
				return nil
			}
			if old.Phase == "FROZEN" || f.Epoch <= old.Epoch {
				return ErrFence
			}
			_, err = tx.Exec(ctx, `UPDATE runtime.recovery_barrier SET epoch=$1,
                recovery_set_id=$2,phase='FROZEN',accepted_at=clock_timestamp(),released_at=NULL
                WHERE singleton`, f.Epoch, f.SetID)
		} else {
			if !same || old.Phase == "OPEN" {
				return ErrFence
			}
			if old.Phase == "RELEASED" {
				out = old
				return nil
			}
			_, err = tx.Exec(ctx, `UPDATE runtime.recovery_barrier SET phase='RELEASED',
                released_at=clock_timestamp() WHERE singleton`)
		}
		if err != nil {
			return err
		}
		out, err = read(ctx, tx, "")
		return err
	})
	return out, err
}

// Ready closes every service's readiness on an operator freeze or a restored
// database that has not passed privacy/object verification. Missing state fails
// closed. Liveness is deliberately independent of this check.
func Ready(ctx context.Context, db Queryer) error {
	var open bool
	err := db.QueryRow(ctx, `SELECT b.phase NOT IN ('FROZEN','RESTORING') AND NOT c.restore_required
        FROM runtime.recovery_barrier b CROSS JOIN app.runtime_control c
        WHERE b.singleton AND c.singleton`).Scan(&open)
	if err != nil {
		return err
	}
	if !open {
		return ErrClosed
	}
	return nil
}

// ReadyEpoch permits initial bootstrap only before any restore. An old service
// configuration must never serve restored reads just because gates are open.
func ReadyEpoch(ctx context.Context, db Queryer, epoch string) error {
	if !validUUID(epoch) {
		return ErrFence
	}
	var open bool
	err := db.QueryRow(ctx, `SELECT b.phase NOT IN ('FROZEN','RESTORING') AND NOT c.restore_required
 AND (c.recovery_epoch=$1 OR (c.recovery_epoch IS NULL AND b.restore_id IS NULL))
 FROM runtime.recovery_barrier b CROSS JOIN app.runtime_control c WHERE b.singleton AND c.singleton`, epoch).Scan(&open)
	if err != nil {
		return err
	}
	if !open {
		return ErrClosed
	}
	return nil
}
