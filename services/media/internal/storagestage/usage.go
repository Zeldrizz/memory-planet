package storagestage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/shards"
	"memoryplanet/platform/shardstage"
)

// The temporary projection pins the source version and checks any already
// committed primary before its data is used on a retry.
func stageUsageRevisions(ctx context.Context, source pgx.Tx, primaries map[string]pgx.Tx, catalog *shards.Catalog) error {
	table := shardstage.Table{
		Schema: "pg_temp", Name: "legacy_media_usage", Key: []string{"owner_id"}, Columns: []string{"owner_id", "usage_revision"},
	}
	for id, target := range primaries {
		if _, err := target.Exec(ctx, `CREATE TEMP TABLE legacy_media_usage (
			owner_id uuid PRIMARY KEY,usage_revision bigint NOT NULL CHECK(usage_revision>0)
		) ON COMMIT DROP`); err != nil {
			return fmt.Errorf("target %s could not stage usage revisions", id)
		}
	}
	writer := shardstage.NewWriter(table, primaries)
	rows, err := source.Query(ctx, `SELECT owner_id::text,jsonb_build_object('owner_id',owner_id,'usage_revision',usage_revision)
		FROM app.storage_accounts`)
	if err != nil {
		return errors.New("source Media usage revisions unavailable")
	}
	defer rows.Close()
	for rows.Next() {
		var owner string
		var row json.RawMessage
		if err := rows.Scan(&owner, &row); err != nil {
			return errors.New("invalid source Media usage revision")
		}
		route, err := catalog.Owner(owner)
		if err != nil {
			return errors.New("invalid source Media usage owner")
		}
		if err := writer.Add(ctx, route.ShardID, row); err != nil {
			return err
		}
	}
	if rows.Err() != nil {
		return errors.New("source Media usage scan did not complete")
	}
	if _, err := writer.Finish(ctx); err != nil {
		return err
	}
	for id, target := range primaries {
		var differs bool
		err := target.QueryRow(ctx, `SELECT EXISTS(
			SELECT 1 FROM app.storage_accounts q LEFT JOIN pg_temp.legacy_media_usage r USING(owner_id)
			WHERE r.usage_revision IS DISTINCT FROM q.usage_revision)`).Scan(&differs)
		if err != nil || differs {
			return fmt.Errorf("target %s changed historical usage revisions", id)
		}
	}
	return nil
}
