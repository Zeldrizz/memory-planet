package migrations

import (
	"context"
	"embed"

	"memoryplanet/platform/events"
	migration "memoryplanet/platform/migrations"
)

//go:embed *.sql
var files embed.FS

func Apply(ctx context.Context, dsn string) error {
	steps := []migration.Migration{{Name: "000000_transport.sql", SQL: events.Schema}}
	entries, err := files.ReadDir(".")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		source, err := files.ReadFile(entry.Name())
		if err != nil {
			return err
		}
		steps = append(steps, migration.Migration{Name: entry.Name(), SQL: string(source)})
	}
	steps = append(steps, migration.Migration{Name: "910000_transport_owners.sql", SQL: events.OwnerSchema})
	return migration.Apply(ctx, dsn, "archives", steps, runtimePolicy)
}
