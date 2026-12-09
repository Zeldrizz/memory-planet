//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/shards"
)

// Keep failure diagnostics bounded: no SQL, row values or credentials.
func logMapReadFailure(t *testing.T, started time.Time, err error) {
	t.Helper()
	if err == nil {
		return
	}
	var sql *pgconn.PgError
	state := ""
	if errors.As(err, &sql) {
		state = sql.Code
	}
	t.Log("map read failure", "elapsed", time.Since(started),
		"deadline", errors.Is(err, context.DeadlineExceeded),
		"cancelled", errors.Is(err, context.Canceled),
		"pre_sql_admission", shards.IsAdmissionRejected(err),
		"sqlstate", state, "cause", diagnostics.Cause(err))
}

type mapRootCounterKey struct{}

func countMapRoots(ctx context.Context) (context.Context, *atomic.Int64) {
	counter := &atomic.Int64{}
	return context.WithValue(ctx, mapRootCounterKey{}, counter), counter
}

func observeMapRoot(ctx context.Context, _ pgx.Tx, _ shards.Route) error {
	if counter, ok := ctx.Value(mapRootCounterKey{}).(*atomic.Int64); ok {
		counter.Add(1)
	}
	return nil
}
