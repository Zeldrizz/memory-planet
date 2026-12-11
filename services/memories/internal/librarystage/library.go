// Package librarystage copies frozen library data into initialized, closed primaries.
package librarystage

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/shards"
	"memoryplanet/platform/shardstage"
)

// Copy preserves object identities and participant records. Media payloads,
// workflow admission and reopening runtime access are separate operations.
func Copy(ctx context.Context, sourceDSN, sourceSet string, catalog *shards.Catalog, directory string) (map[string]uint64, error) {
	return shardstage.Copy(ctx, sourceDSN, sourceSet, catalog, directory, shardstage.Plan{
		Service: "memories", Projections: projections, BeforeCopy: checkLibrary,
	})
}

func checkLibrary(ctx context.Context, tx pgx.Tx, _ map[string]pgx.Tx) error {
	var crossOwner bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM app.collection_memories m JOIN app.collections c ON c.id=m.collection_id
		WHERE m.owner_id<>c.owner_id)`).Scan(&crossOwner); err != nil {
		return errors.New("cannot verify album ownership")
	}
	if crossOwner {
		return errors.New("source includes cross-owner album links that need a verified reconciliation")
	}
	if err := checkPrivacy(ctx, tx); err != nil {
		return err
	}
	if err := checkPrivacyJobs(ctx, tx); err != nil {
		return err
	}
	return checkCommandReceipts(ctx, tx)
}
