package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"memoryplanet/platform/correlation"
	"memoryplanet/platform/database"
	"memoryplanet/platform/fault"
)

type Database interface {
	database.Beginner
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

type Store struct {
	Pool  Database
	Epoch string
	Actor string
}

func (s *Store) InTx(ctx context.Context, fn func(pgx.Tx) error) error {
	return Translate(database.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(
			ctx,
			`SELECT set_config('app.recovery_epoch',$1,true),set_config('app.correlation_id',$2,true)`,
			s.Epoch,
			correlation.From(ctx),
		); err != nil {
			return err
		}
		// Adopt an empty epoch before taking a shared lock: concurrent first
		// requests must not deadlock by both upgrading SHARE to UPDATE.
		if _, err := tx.Exec(ctx, `UPDATE app.runtime_control SET recovery_epoch=$1
            WHERE singleton AND recovery_epoch IS NULL AND NOT restore_required`, s.Epoch); err != nil {
			return err
		}
		var epoch *string
		var blocked bool
		if err := tx.QueryRow(ctx, `SELECT recovery_epoch::text,restore_required
            FROM app.runtime_control WHERE singleton FOR SHARE`).Scan(&epoch, &blocked); err != nil {
			return err
		}
		if blocked || epoch == nil || *epoch != s.Epoch {
			return fault.New("dependency_unavailable")
		}
		return fn(tx)
	}))
}

func Translate(err error) error {
	if err == nil {
		return nil
	}
	var application *fault.Error
	if errors.As(err, &application) {
		return err
	}
	if database.IsConnectionFailure(err) {
		return fault.Wrap("dependency_unavailable", err)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return fault.Wrap("resource_not_found", err)
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		switch pg.Code {
		case "23505", "23514":
			return fault.Wrap("state_conflict", err)
		case "23503":
			return fault.Wrap("resource_not_found", err)
		case "40001", "40P01", "57014", "55000", "53300", "57P01", "08006":
			return fault.Wrap("dependency_unavailable", err)
		}
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return fault.Wrap("dependency_unavailable", err)
	}
	return fmt.Errorf("media database operation: %w", err)
}
