package migrations

import (
	"context"
	"embed"

	"memoryplanet/platform/events"
	migration "memoryplanet/platform/migrations"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/shardstage"
)

//go:embed *.sql
var files embed.FS

func Apply(ctx context.Context, dsn string) error {
	steps, err := mediaMigrations()
	if err != nil {
		return err
	}
	return migration.Apply(ctx, dsn, "media", steps, runtimePolicy)
}

func mediaMigrations() ([]migration.Migration, error) {
	steps := []migration.Migration{{Name: "000000_transport.sql", SQL: events.Schema}}
	entries, err := files.ReadDir(".")
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		source, err := files.ReadFile(entry.Name())
		if err != nil {
			return nil, err
		}
		steps = append(steps, migration.Migration{Name: entry.Name(), SQL: string(source)})
	}
	steps = append(steps,
		migration.Migration{Name: "900000_shard_routes.sql", SQL: shards.Schema},
		migration.Migration{Name: "900001_shard_global.sql", SQL: shards.GlobalSchema},
		migration.Migration{Name: "900002_shard_batch.sql", SQL: shards.BatchSchema},
		migration.Migration{Name: "900006_shard_control.sql", SQL: shards.ControlSchema},
		migration.Migration{Name: "910000_transport_owners.sql", SQL: events.OwnerSchema},
		migration.Migration{Name: "920000_stage_source.sql", SQL: shardstage.SourceSchema},
	)
	return steps, nil
}
