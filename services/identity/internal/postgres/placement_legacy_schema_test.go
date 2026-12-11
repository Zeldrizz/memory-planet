//go:build integration

package postgres_test

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/events"
	migration "memoryplanet/platform/migrations"
	"memoryplanet/platform/testkit"
)

// The first schema predates shard tables, login indices and event-owner fields.
// Apply its checked-in migrations directly so a compatibility test cannot pass
// solely because a current schema filled fields that were absent historically.
func legacyPlacementDB(t *testing.T, ctx context.Context, node testkit.SQLShardNode) (string, *pgx.Conn) {
	t.Helper()
	_, path, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot locate historical Identity migrations")
	}
	candidates := []string{
		filepath.Join(filepath.Dir(path), "../../migrations/0000*.sql"),
		"services/identity/migrations/0000*.sql",
		"../../migrations/0000*.sql",
	}
	var files []string
	for _, candidate := range candidates {
		var err error
		files, err = filepath.Glob(candidate)
		if err != nil {
			t.Fatal(err)
		}
		if len(files) > 0 {
			break
		}
	}
	steps := []migration.Migration{{Name: "000000_transport.sql", SQL: events.Schema}}
	for _, file := range files {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		steps = append(steps, migration.Migration{Name: filepath.Base(file), SQL: string(raw)})
	}
	if len(steps) < 2 {
		t.Fatal("historical Identity migrations unavailable")
	}
	return preparePlacementDB(t, ctx, node, func(ctx context.Context, dsn string) error {
		return migration.Apply(ctx, dsn, "identity", steps)
	})
}
