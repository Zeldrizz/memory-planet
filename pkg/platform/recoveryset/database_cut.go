package recoveryset

import (
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/database"
	"memoryplanet/platform/recovery"
)

var walSegment = regexp.MustCompile(`^[0-9A-F]{24}$`)

type CutScope struct {
	Shard        Shard  `json:"shard"`
	SourceEpoch  string `json:"source_epoch"`
	SetID        string `json:"set_id"`
	BarrierEpoch int64  `json:"barrier_epoch"`
}

type DatabasePoint struct {
	Scope    CutScope  `json:"scope"`
	FrozenAt time.Time `json:"frozen_at"`
	MarkedAt time.Time `json:"marked_at"`
	SystemID string    `json:"system_id"`
	Name     string    `json:"name"`
	LSN      string    `json:"lsn"`
	Segment  string    `json:"segment"`
	Timeline uint32    `json:"timeline"`
}

func (s CutScope) valid() bool {
	return s.Shard.valid() && validUUID(s.SourceEpoch) && s.fence().Valid()
}

func (s CutScope) fence() recovery.Fence {
	return recovery.Fence{SetID: s.SetID, Epoch: s.BarrierEpoch}
}

func pointName(setID string) string { return "mp_set_" + strings.ReplaceAll(setID, "-", "") }

func (p DatabasePoint) valid() bool {
	if !p.Scope.valid() || p.Name != pointName(p.Scope.SetID) || !walSegment.MatchString(p.Segment) ||
		!utc(p.FrozenAt) || !utc(p.MarkedAt) || p.MarkedAt.Before(p.FrozenAt) {
		return false
	}
	timeline, _ := strconv.ParseUint(p.Segment[:8], 16, 32)
	id, idErr := strconv.ParseUint(p.SystemID, 10, 64)
	position, positionOK := lsn(p.LSN)
	return timeline != 0 && uint32(timeline) == p.Timeline && idErr == nil && id > 0 &&
		strconv.FormatUint(id, 10) == p.SystemID && positionOK && position > 0
}

func verifyCutIdentity(ctx context.Context, db recovery.Queryer, scope CutScope) error {
	if !scope.valid() {
		return ErrManifest
	}
	var matches bool
	err := db.QueryRow(ctx, `SELECT s.service=$1 AND s.shard_id=$2 AND s.recovery_epoch=$3
    AND b.database_id=$4 AND current_user=$5 AND NOT pg_is_in_recovery()
FROM runtime.shard_identity s CROSS JOIN runtime.recovery_barrier b
WHERE s.singleton AND b.singleton`, scope.Shard.Service, scope.Shard.ID, scope.SourceEpoch,
		scope.Shard.DatabaseID, "mp_"+scope.Shard.Service+"_owner").Scan(&matches)
	if err != nil {
		return err
	}
	if !matches {
		return recovery.ErrFence
	}
	return nil
}

// SetDatabaseCut changes only the primary specified in the independent
// topology. A failed operation does not release an already frozen primary.
func SetDatabaseCut(ctx context.Context, conn *pgx.Conn, scope CutScope, freeze bool) (recovery.Status, error) {
	if err := verifyCutIdentity(ctx, conn, scope); err != nil {
		return recovery.Status{}, err
	}
	return recovery.ChangeExpected(ctx, conn, scope.fence(), freeze, scope.Shard.DatabaseID)
}

func verifyFrozen(ctx context.Context, db recovery.Queryer, scope CutScope, lock bool) (time.Time, error) {
	if err := verifyCutIdentity(ctx, db, scope); err != nil {
		return time.Time{}, err
	}
	sql := `SELECT accepted_at FROM runtime.recovery_barrier
WHERE singleton AND database_id=$1 AND recovery_set_id=$2 AND epoch=$3 AND phase='FROZEN'`
	if lock {
		sql += " FOR SHARE"
	}
	var frozen time.Time
	err := db.QueryRow(ctx, sql, scope.Shard.DatabaseID, scope.SetID, scope.BarrierEpoch).Scan(&frozen)
	return frozen.UTC().Truncate(time.Second), err
}

func VerifyFrozenDatabase(ctx context.Context, conn *pgx.Conn, scope CutScope) error {
	_, err := verifyFrozen(ctx, conn, scope, false)
	return err
}

// MarkDatabasePoint reserves the name durably before calling PostgreSQL's
// nontransactional WAL function. A lost result consumes the name. A completed
// operation returns the recorded point and can safely prompt archiving again.
func MarkDatabasePoint(ctx context.Context, conn *pgx.Conn, scope CutScope) (DatabasePoint, error) {
	var point DatabasePoint
	var claimed bool
	err := database.InTx(ctx, conn, func(tx pgx.Tx) error {
		if _, err := verifyFrozen(ctx, tx, scope, true); err != nil {
			return err
		}
		// This schema is outside app/runtime's write guards. It is private to
		// the migration owner and tracks operations while user writes are frozen.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('recovery-operator/points',0))`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS recovery_operator;
REVOKE ALL ON SCHEMA recovery_operator FROM PUBLIC;
CREATE TABLE IF NOT EXISTS recovery_operator.points (
    set_id uuid PRIMARY KEY,
    scope jsonb NOT NULL,
    point jsonb
);
REVOKE ALL ON recovery_operator.points FROM PUBLIC`); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO recovery_operator.points(set_id,scope)
VALUES($1,$2) ON CONFLICT(set_id) DO NOTHING`, scope.SetID, scope)
		if err != nil {
			return err
		}
		claimed = tag.RowsAffected() == 1
		if claimed {
			return nil
		}
		var previous CutScope
		var saved *DatabasePoint
		if err = tx.QueryRow(ctx, `SELECT scope,point FROM recovery_operator.points WHERE set_id=$1`,
			scope.SetID).Scan(&previous, &saved); err != nil {
			return err
		}
		if saved == nil {
			return errors.New("restore point result unknown; this set's name cannot be reused")
		}
		if previous != scope || saved.Scope != scope || !saved.valid() {
			return recovery.ErrFence
		}
		point = *saved
		return nil
	})
	if err != nil {
		return DatabasePoint{}, err
	}
	if claimed {
		point, err = writeDatabasePoint(ctx, conn, scope)
		if err != nil {
			return DatabasePoint{}, err
		}
	}
	return point, database.InTx(ctx, conn, func(tx pgx.Tx) error {
		if _, err := verifyFrozen(ctx, tx, scope, true); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `SELECT pg_switch_wal()`)
		return err
	})
}

func writeDatabasePoint(ctx context.Context, conn *pgx.Conn, scope CutScope) (DatabasePoint, error) {
	point := DatabasePoint{Scope: scope, Name: pointName(scope.SetID)}
	err := database.InTx(ctx, conn, func(tx pgx.Tx) error {
		frozen, err := verifyFrozen(ctx, tx, scope, true)
		if err != nil {
			return err
		}
		point.FrozenAt = frozen
		if err = tx.QueryRow(ctx, `SELECT system_identifier::text FROM pg_control_system()`).Scan(&point.SystemID); err != nil {
			return err
		}
		if err = tx.QueryRow(ctx, `SELECT pg_create_restore_point($1)::text,clock_timestamp()`, point.Name).
			Scan(&point.LSN, &point.MarkedAt); err != nil {
			return err
		}
		point.MarkedAt = point.MarkedAt.UTC().Truncate(time.Second)
		if err = tx.QueryRow(ctx, `SELECT pg_walfile_name($1::pg_lsn)`, point.LSN).Scan(&point.Segment); err != nil {
			return err
		}
		if !walSegment.MatchString(point.Segment) {
			return errors.New("PostgreSQL returned an invalid WAL segment")
		}
		timeline, _ := strconv.ParseUint(point.Segment[:8], 16, 32)
		point.Timeline = uint32(timeline)
		if !point.valid() {
			return errors.New("incomplete PostgreSQL restore point")
		}
		tag, err := tx.Exec(ctx, `UPDATE recovery_operator.points SET point=$2
WHERE set_id=$1 AND point IS NULL`, scope.SetID, point)
		if err == nil && tag.RowsAffected() != 1 {
			return fmt.Errorf("%w: restore point claim changed", ErrManifest)
		}
		return err
	})
	return point, err
}

func (m Manifest) verifyDatabasePoint(input io.Reader, d Database) (DatabasePoint, error) {
	var point DatabasePoint
	if err := Decode(input, &point); err != nil {
		return DatabasePoint{}, err
	}
	expected := CutScope{Shard: d.Shard, SourceEpoch: m.SourceEpoch, SetID: m.ID, BarrierEpoch: m.BarrierEpoch}
	if !point.valid() || point.Scope != expected || point.SystemID != d.SystemID ||
		point.Name != d.RestorePoint || point.LSN != d.TargetLSN || point.Timeline != d.Timeline ||
		!m.evidenceTime(point.FrozenAt) || !m.evidenceTime(point.MarkedAt) || point.MarkedAt.After(d.WALThroughAt) {
		return DatabasePoint{}, fmt.Errorf("%w: recorded database cut differs from the manifest", ErrManifest)
	}
	return point, nil
}
