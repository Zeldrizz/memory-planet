package shards

import (
	"context"
	"errors"
	"path/filepath"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/database"
)

// EndpointDSN reads only a credential named by the validated catalogue. The
// returned secret belongs to the caller and must never be logged.
func EndpointDSN(catalog *Catalog, directory, id string) (string, error) {
	if catalog == nil {
		return "", errors.New("shard catalogue required")
	}
	for _, endpoint := range catalog.endpoints {
		if endpoint.ID == id {
			return readDSN(filepath.Join(directory, endpoint.DSNFile))
		}
	}
	return "", errors.New("unknown database shard")
}

// OpenMigration preserves the shard SDK entry point. All callers share the
// database package's strict connection policy and owned-primary validation.
func OpenMigration(ctx context.Context, dsn, service string) (*pgx.Conn, error) {
	return database.OpenMigration(ctx, dsn, service)
}
