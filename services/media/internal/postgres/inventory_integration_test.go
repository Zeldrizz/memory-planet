//go:build integration

package postgres_test

import (
	"reflect"
	"testing"

	"github.com/google/uuid"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/storage"
	"memoryplanet/platform/fault"
)

func TestInventoryPersistsExactPageAcrossReplacementLease(t *testing.T) {
	for _, kind := range []string{"OBJECTS", "MULTIPARTS"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			store := fixtureStore(t)
			page, err := store.ClaimInventory(ctx, kind)
			if err != nil || page == nil || page.Loaded || page.Position != 0 {
				t.Fatal("first claim", page, err)
			}
			if duplicate, err := store.ClaimInventory(ctx, kind); err != nil || duplicate != nil {
				t.Fatal("active lease stolen", duplicate, err)
			}
			items := []storage.InventoryItem{{Key: "retired/first"}, {Key: "retired/second"}}
			if kind == "MULTIPARTS" {
				items[0].MultipartID, items[1].MultipartID = "opaque/first", "opaque/second"
			}
			if err := store.StoreInventoryPage(ctx, *page, items, "opaque-next"); err != nil {
				t.Fatal(err)
			}
			if err := store.StoreInventoryPage(ctx, *page, items, "replacement"); fault.Code(err) != "state_conflict" {
				t.Fatal("page overwritten", err)
			}
			if err := store.AdvanceInventory(ctx, *page, "opaque-next"); fault.Code(err) != "state_conflict" {
				t.Fatal("unfinished page skipped", err)
			}
			if err := store.AdvanceInventoryItem(ctx, *page); err != nil {
				t.Fatal(err)
			}
			if err := store.AdvanceInventoryItem(ctx, *page); fault.Code(err) != "state_conflict" {
				t.Fatal("duplicate acknowledgement skipped next item", err)
			}
			if _, err := store.Pool.Exec(ctx, `UPDATE app.inventory_cursors SET lease_until=clock_timestamp()-interval '1 second' WHERE kind=$1`, kind); err != nil {
				t.Fatal(err)
			}
			replacement, err := store.ClaimInventory(ctx, kind)
			if err != nil || replacement == nil || replacement.Lease == page.Lease || !replacement.Loaded || replacement.Position != 1 || replacement.Cursor != "" || replacement.Next != "opaque-next" || !reflect.DeepEqual(replacement.Items, items) {
				t.Fatal("saved page not resumed", replacement, err)
			}
			page.Position = 1
			if err := store.AdvanceInventoryItem(ctx, *page); fault.Code(err) != "state_conflict" {
				t.Fatal("old worker acknowledged replacement work", err)
			}
			changed := *replacement
			changed.Epoch = uuid.NewString()
			if err := store.AdvanceInventory(ctx, changed, "opaque-next"); fault.Code(err) != "state_conflict" {
				t.Fatal("wrong epoch completed page", err)
			}
			if err := store.AdvanceInventoryItem(ctx, *replacement); err != nil {
				t.Fatal(err)
			}
			if err := store.AdvanceInventory(ctx, *replacement, "unlisted-next"); fault.Code(err) != "state_conflict" {
				t.Fatal("provider token substituted", err)
			}
			if err := store.AdvanceInventory(ctx, *replacement, "opaque-next"); err != nil {
				t.Fatal(err)
			}
			next, err := store.ClaimInventory(ctx, kind)
			if err != nil || next == nil || next.Loaded || next.Position != 0 || next.Cursor != "opaque-next" {
				t.Fatal("next listing", next, err)
			}
			if err := store.StoreInventoryPage(ctx, *next, nil, ""); err != nil {
				t.Fatal("empty final page", err)
			}
			if err := store.AdvanceInventory(ctx, *next, ""); err != nil {
				t.Fatal("finish scan", err)
			}
			if early, err := store.ClaimInventory(ctx, kind); err != nil || early != nil {
				t.Fatal("completed scan ignored interval", early, err)
			}
		})
	}
}

func TestInventoryEpochMismatchDoesNotAdoptOldCursor(t *testing.T) {
	store := fixtureStore(t)
	ctx := t.Context()
	page, err := store.ClaimInventory(ctx, "OBJECTS")
	if err != nil || page == nil {
		t.Fatal(err)
	}
	other := &postgres.Store{Pool: store.Pool, Epoch: uuid.NewString()}
	if claim, err := other.ClaimInventory(ctx, "OBJECTS"); fault.Code(err) != "dependency_unavailable" || claim != nil {
		t.Fatal("old cursor adopted in another epoch", claim, err)
	}
	if _, err := store.Pool.Exec(ctx, `UPDATE app.inventory_cursors SET recovery_epoch=$1,lease_token=NULL,lease_until=NULL WHERE kind='OBJECTS'`, other.Epoch); err != nil {
		t.Fatal(err)
	}
	if claim, err := store.ClaimInventory(ctx, "OBJECTS"); err != nil || claim != nil {
		t.Fatal("cursor epoch ignored", claim, err)
	}
	if _, err := store.Pool.Exec(ctx, `UPDATE app.inventory_cursors SET recovery_epoch=$1,lease_token=$2,lease_until=clock_timestamp()+interval '90 seconds' WHERE kind='OBJECTS'`, store.Epoch, page.Lease); err != nil {
		t.Fatal(err)
	}
	invalid := *page
	invalid.Lease = uuid.NewString()
	if err := store.StoreInventoryPage(ctx, invalid, []storage.InventoryItem{{Key: "key"}}, "next"); fault.Code(err) != "state_conflict" {
		t.Fatal("foreign lease saved page", err)
	}
	if err := store.StoreInventoryPage(ctx, *page, []storage.InventoryItem{{Key: ""}}, "next"); fault.Code(err) != "invalid_request" {
		t.Fatal("invalid manifest stored", err)
	}
	if _, err := store.ClaimInventory(ctx, "INVALID"); fault.Code(err) != "invalid_request" {
		t.Fatal("unknown kind accepted", err)
	}
}
