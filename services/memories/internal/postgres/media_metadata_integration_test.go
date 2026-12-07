//go:build integration

package postgres_test

import (
	"context"
	"testing"

	wire "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
)

func TestMetadataCannotApplyFromReprocessedOrDeletedAttachment(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, store, dir)
	memoryID := emptyMemory(t, store, dir, owner)
	reserved := reservation(t, store, dir, owner, memoryID)
	bind(t, store, dir, reserved)
	if _, err := store.ApplyAttachment(ctx, readyResult(reserved.Fence), dir.statuses[owner]); err != nil {
		t.Fatal(err)
	}
	var status wire.LogicalStatus
	patch := memory.Patch{
		Location: memory.Optional[memory.Location]{
			Set:   true,
			Value: &memory.Location{Lon: 69.24, Lat: 41.3, Source: "EXIF_ACCEPTED"},
		},
	}
	if err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		var err error
		status, err = repo.InspectAttachment(ctx, owner, reserved.Fence.AssetID)
		if err != nil {
			return err
		}
		out, err := repo.ApplyMediaMetadata(
			ctx,
			command(owner, "POST /api/v1/memories/"+memoryID+"/apply-metadata"),
			memoryID,
			1,
			status,
			patch,
			keyring(),
		)
		if err != nil || out.ID != memoryID {
			return err
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		_, err := repo.ReprocessMedia(
			ctx,
			command(owner, "POST /api/v1/media/"+status.Fence.AssetID+"/reprocess"),
			status.Fence.AssetID,
			status.Version,
		)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		_, err := repo.ApplyMediaMetadata(
			ctx,
			command(owner, "POST /api/v1/memories/"+memoryID+"/apply-metadata"),
			memoryID,
			2,
			status,
			patch,
			keyring(),
		)
		return err
	})
	if fault.Code(err) != "state_conflict" {
		t.Fatal("old metadata snapshot bypassed lifecycle", err)
	}
}
