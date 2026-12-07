//go:build integration

package postgres_test

import (
	"context"
	"testing"

	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/storage"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
)

func TestStorageTrashPagesRejectChangedLifecycleAndDeletedOwners(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, s, dir)
	id := emptyMemory(t, s, dir, owner)
	query := wire.TrashQuery{RecoveryEpoch: s.Epoch}
	before, err := s.TrashPage(ctx, dir.statuses[owner], query)
	if err != nil || len(before.IDs) != 0 {
		t.Fatal(before, err)
	}
	if err = scoped(t, s, dir, owner, func(request *postgres.Store) error {
		_, err := request.TransitionMemory(
			ctx,
			command(owner, "POST /api/v1/memories/"+id+"/trash"),
			id,
			1,
			"trash",
			keyring(),
		)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	query.Revision = before.Revision
	if _, err = s.TrashPage(ctx, dir.statuses[owner], query); fault.Code(err) != "version_conflict" {
		t.Fatal("changed lifecycle accepted", err)
	}
	query.Revision = 0
	page, err := s.TrashPage(ctx, dir.statuses[owner], query)
	if err != nil || len(page.IDs) != 1 || page.IDs[0] != id || page.Next != "" {
		t.Fatal(page, err)
	}
	deleted := dir.statuses[owner]
	deleted.State = "DELETING"
	deleted.Generation++
	if _, err = s.TrashPage(ctx, deleted, query); fault.Code(err) != "resource_not_found" {
		t.Fatal("deleted owner's lifecycle disclosed", err)
	}
}
