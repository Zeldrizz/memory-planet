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
	return shardstage.Copy(ctx, sourceDSN, sourceSet, catalog, directory, plan(catalog.Epoch()))
}

// Verify checks the rows and any selected cards within the same snapshots.
func Verify(ctx context.Context, sourceDSN, sourceSet string, catalog *shards.Catalog, directory string, samples ...CardSample) (map[string]uint64, error) {
	verification := plan(catalog.Epoch())
	if len(samples) > 0 {
		verification.BeforeCopy = func(ctx context.Context, source pgx.Tx, primaries map[string]pgx.Tx) error {
			if err := checkLibrary(ctx, source, primaries); err != nil {
				return err
			}
			return checkCardSamples(ctx, source, primaries, catalog, samples)
		}
	}
	counts, err := shardstage.Verify(ctx, sourceDSN, sourceSet, catalog, directory, verification)
	if err == nil && len(samples) > 0 {
		counts["card_samples"] = uint64(len(samples))
	}
	return counts, err
}

func plan(epoch string) shardstage.Plan {
	return shardstage.Plan{Service: "memories", Projections: projections(epoch), BeforeCopy: checkLibrary}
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
	var mismatchedUpload bool
	if err := tx.QueryRow(ctx, `
SELECT EXISTS (
    SELECT FROM app.upload_sagas u JOIN app.attachment_slots a ON a.id=u.asset_id
    WHERE a.owner_id<>u.owner_id OR a.upload_session_id IS DISTINCT FROM u.id
)`).Scan(&mismatchedUpload); err != nil {
		return errors.New("cannot verify upload ownership")
	}
	if mismatchedUpload {
		return errors.New("upload saga has no matching attachment slot")
	}
	if err := checkPendingRemoval(ctx, tx); err != nil {
		return err
	}
	if err := checkPrivacy(ctx, tx); err != nil {
		return err
	}
	if err := checkPendingUploads(ctx, tx); err != nil {
		return err
	}
	if err := checkWorkflowJobs(ctx, tx); err != nil {
		return err
	}
	if err := checkArchiveHistory(ctx, tx); err != nil {
		return err
	}
	return checkCommandReceipts(ctx, tx)
}
