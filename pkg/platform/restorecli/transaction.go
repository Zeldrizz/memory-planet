package restorecli

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/recovery"
)

// Transaction executes a bounded owner step on an already prepared, closed
// restore target. It cannot initialize another restore or enable runtime access.
func Transaction(
	ctx context.Context,
	path, owner string,
	apply func(pgx.Tx, recovery.RestoreTarget) error,
) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return TransactionUntilDeadline(ctx, path, owner, apply)
}

// TransactionUntilDeadline uses a caller-selected deadline for streaming one
// primary's replica inventory. The same role and recovery barrier apply.
func TransactionUntilDeadline(
	ctx context.Context,
	path, owner string,
	apply func(pgx.Tx, recovery.RestoreTarget) error,
) error {
	if _, ok := ctx.Deadline(); !ok {
		return errors.New("restore transaction deadline required")
	}
	cfg, err := load(path, owner)
	if err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, cfg.DSN)
	if err != nil {
		return errors.New("restore database unavailable")
	}
	defer conn.Close(context.Background())
	if _, err = conn.Exec(ctx, "SET ROLE "+pgx.Identifier{"mp_" + owner + "_owner"}.Sanitize()); err != nil {
		return err
	}
	return recovery.InRestoreTx(ctx, conn, cfg.Target, func(tx pgx.Tx) error { return apply(tx, cfg.Target) })
}
