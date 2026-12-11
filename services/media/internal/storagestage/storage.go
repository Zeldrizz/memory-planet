// Package storagestage transfers a frozen Media catalogue and validates the
// physical quota ledger before committing the closed target primaries.
package storagestage

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"memoryplanet/media/internal/postgres"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/shardstage"
)

// Copy preserves object identities and accounting. Object bodies are checked
// separately against the configured storage generation before access opens.
func Copy(ctx context.Context, sourceDSN, sourceSet string, catalog *shards.Catalog, directory string) (map[string]uint64, error) {
	if catalog == nil || catalog.Service() != "media" || catalog.ControlShard() == "" {
		return nil, errors.New("Media staging requires its control primary")
	}
	return shardstage.Copy(ctx, sourceDSN, sourceSet, catalog, directory, shardstage.Plan{
		Service: "media", Projections: projections(catalog.Epoch()),
		ExtraLocks: []shardstage.Table{
			{Schema: "app", Name: "storage_policy"},
			{Schema: "app", Name: "quota_policy_genesis"},
			{Schema: "app", Name: "archive_global_capacity"},
			{Schema: "app", Name: "archive_capacity"},
			{Schema: "app", Name: "archive_global_reservations"},
			{Schema: "app", Name: "archive_admission_receipts"},
		},
		BeforeCopy: func(ctx context.Context, source pgx.Tx, primaries map[string]pgx.Tx) error {
			if err := prepareMedia(ctx, source, primaries); err != nil {
				return err
			}
			if err := stageUsageRevisions(ctx, source, primaries, catalog); err != nil {
				return err
			}
			return postgres.StageLegacyArchiveAdmissions(ctx, source, primaries, catalog)
		},
		AfterCopy: verifyCopiedMedia,
	})
}

func prepareMedia(ctx context.Context, source pgx.Tx, primaries map[string]pgx.Tx) error {
	if err := checkPendingRemoval(ctx, source); err != nil {
		return err
	}
	if err := verifyLedger(ctx, source); err != nil {
		return fmt.Errorf("source: %w", err)
	}
	if err := verifyEpochs(ctx, source); err != nil {
		return fmt.Errorf("source: %w", err)
	}
	if err := checkTransferJobs(ctx, source); err != nil {
		return fmt.Errorf("source: %w", err)
	}
	if err := checkProcessingJobs(ctx, source); err != nil {
		return fmt.Errorf("source: %w", err)
	}
	var limit, version int64
	if err := source.QueryRow(ctx, `SELECT default_limit_bytes,version FROM app.storage_policy WHERE singleton`).
		Scan(&limit, &version); err != nil || limit < 0 || version < 1 {
		return errors.New("source quota policy unavailable")
	}
	for id, target := range primaries {
		var baseline, active bool
		var currentLimit, currentVersion int64
		err := target.QueryRow(ctx, `SELECT p.default_limit_bytes,p.version,
			p.default_limit_bytes=1073741824 AND p.version=1,
			EXISTS(SELECT FROM app.quota_policy_genesis)
			FROM app.storage_policy p WHERE p.singleton FOR UPDATE`).
			Scan(&currentLimit, &currentVersion, &baseline, &active)
		if err != nil || active {
			return fmt.Errorf("target %s requires a quota policy before genesis", id)
		}
		if currentLimit != limit || currentVersion != version {
			if !baseline {
				return fmt.Errorf("target %s already has a different quota policy", id)
			}
			if _, err := target.Exec(ctx, `UPDATE app.storage_policy SET default_limit_bytes=$1,version=$2 WHERE singleton`,
				limit, version); err != nil {
				return fmt.Errorf("target %s could not stage its quota policy", id)
			}
		}
		if _, err := target.Exec(ctx, "SET CONSTRAINTS app.physical_assets_economy_variant_id_fkey DEFERRED"); err != nil {
			return fmt.Errorf("target %s cannot defer the economy variant reference", id)
		}
	}
	return nil
}

func verifyCopiedMedia(ctx context.Context, primaries map[string]pgx.Tx) error {
	for id, target := range primaries {
		// Inserting the original blob/asset rows advances the normal live
		// usage clock. The closed copy must keep the original snapshot clock.
		if _, err := target.Exec(ctx, `UPDATE app.storage_accounts AS q SET usage_revision=r.usage_revision
			FROM pg_temp.legacy_media_usage AS r WHERE q.owner_id=r.owner_id`); err != nil {
			return fmt.Errorf("target %s could not restore its usage revisions", id)
		}
		if err := verifyLedger(ctx, target); err != nil {
			return fmt.Errorf("target %s: %w", id, err)
		}
		if err := verifyEpochs(ctx, target); err != nil {
			return fmt.Errorf("target %s: %w", id, err)
		}
	}
	return nil
}

func verifyLedger(ctx context.Context, tx pgx.Tx) error {
	var mismatch bool
	err := tx.QueryRow(ctx, `WITH committed AS (
		SELECT owner_id,sum(accounted_bytes) AS bytes FROM app.blob_objects GROUP BY owner_id
	), reserved_entries AS (
		SELECT owner_id,reservation_bytes AS bytes FROM app.upload_sessions
		WHERE NOT reservation_settled AND archive_workflow_id IS NULL
		UNION ALL SELECT owner_id,remaining_bytes FROM app.import_item_budgets WHERE NOT closed
	), reserved AS (
		SELECT owner_id,sum(bytes) AS bytes FROM reserved_entries GROUP BY owner_id
	)
	SELECT EXISTS (
		SELECT 1 FROM app.storage_accounts q
		LEFT JOIN committed c ON c.owner_id=q.owner_id LEFT JOIN reserved r ON r.owner_id=q.owner_id
		WHERE q.committed_bytes IS DISTINCT FROM coalesce(c.bytes,0)
		    OR q.reserved_bytes IS DISTINCT FROM coalesce(r.bytes,0)
	)`).Scan(&mismatch)
	if err != nil {
		return errors.New("cannot verify accounted and reserved Media bytes")
	}
	if mismatch {
		return errors.New("Media quota counters differ from the physical and reservation ledgers")
	}
	err = tx.QueryRow(ctx, `SELECT EXISTS(
		SELECT 1 FROM app.physical_assets a JOIN app.blob_objects b ON b.id=a.original_blob_id
			WHERE a.owner_id<>b.owner_id OR b.asset_id IS DISTINCT FROM a.id
		UNION ALL SELECT 1 FROM app.blob_objects b JOIN app.physical_assets a ON a.id=b.asset_id WHERE b.owner_id<>a.owner_id
		UNION ALL SELECT 1 FROM app.blob_objects b JOIN app.archive_workflows w ON w.id=b.archive_workflow_id
			WHERE b.owner_id<>w.owner_id
		UNION ALL SELECT 1 FROM app.upload_sessions u JOIN app.blob_objects b ON b.id=u.blob_id WHERE u.owner_id<>b.owner_id
		UNION ALL SELECT 1 FROM app.upload_sessions u JOIN app.physical_assets a ON a.id=u.asset_id
			WHERE u.owner_id<>a.owner_id OR u.id<>a.upload_id OR u.blob_id<>a.original_blob_id
		UNION ALL SELECT 1 FROM app.upload_sessions u JOIN app.archive_workflows w ON w.id=u.archive_workflow_id
			WHERE u.owner_id<>w.owner_id
		UNION ALL SELECT 1 FROM app.physical_variants v JOIN app.physical_assets a ON a.id=v.asset_id
			JOIN app.blob_objects b ON b.id=v.blob_id WHERE a.owner_id<>b.owner_id OR a.id IS DISTINCT FROM b.asset_id
		UNION ALL SELECT 1 FROM app.physical_assets a JOIN app.physical_variants v ON v.id=a.economy_variant_id
			WHERE a.id<>v.asset_id
		UNION ALL SELECT 1 FROM app.import_item_budgets b JOIN app.archive_workflows w ON w.id=b.workflow_id
			WHERE b.owner_id<>w.owner_id
		UNION ALL SELECT 1 FROM app.blob_pins p JOIN app.pin_workflows w ON w.id=p.workflow_id
			JOIN app.blob_objects b ON b.id=p.blob_id WHERE b.owner_id<>w.owner_id
	)`).Scan(&mismatch)
	if err != nil {
		return errors.New("cannot verify physical Media relationships")
	}
	if mismatch {
		return errors.New("physical Media relationship has conflicting owners or asset identifiers")
	}
	return nil
}
