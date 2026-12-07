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
	cfg, err := load(path, owner)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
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
