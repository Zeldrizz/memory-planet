//go:build integration

package postgres_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/storage"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/testkit"
)

func TestMediaInventoryCommitResponseLoss(t *testing.T) {
	ctx := t.Context()
	sql := testkit.SQLShards(t, "mp_media_repairs")
	node := sql.Nodes[0]
	if err := migrations.Apply(ctx, node.MigrationDSN); err != nil {
		t.Fatal(err)
	}
	admin, err := pgx.Connect(ctx, node.AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	runtime, err := pgx.Connect(ctx, node.RuntimeDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close(context.Background())
	store := &postgres.Store{Pool: runtime, Epoch: sql.Epoch}
	items := []storage.InventoryItem{{Key: "known/first"}}
	expire := func() {
		t.Helper()
		if _, err := admin.Exec(ctx, `UPDATE app.inventory_cursors SET lease_until=clock_timestamp()-interval '1 second' WHERE kind='OBJECTS'`); err != nil {
			t.Fatal(err)
		}
	}
	claim := func() storage.InventoryPage {
		t.Helper()
		page, err := store.ClaimInventory(ctx, "OBJECTS")
		if err != nil || page == nil {
			t.Fatal("claim", page, err)
		}
		return *page
	}
	for _, stage := range []struct{ name, statement string }{
		{"claim", "UPDATE app.inventory_cursors SET lease_token"},
		{"manifest", "SET pending_page=$4"},
		{"item", "SET page_position=page_position+1"},
		{"page", "SET cursor=$4,pending_page=NULL"},
	} {
		t.Run(stage.name, func(t *testing.T) {
			if _, err := admin.Exec(ctx, `DELETE FROM app.inventory_cursors`); err != nil {
				t.Fatal(err)
			}
			var page storage.InventoryPage
			if stage.name != "claim" {
				page = claim()
			}
			if stage.name == "item" || stage.name == "page" {
				if err := store.StoreInventoryPage(ctx, page, items, "opaque-next"); err != nil {
					t.Fatal(err)
				}
			}
			if stage.name == "page" {
				if err := store.AdvanceInventoryItem(ctx, page); err != nil {
					t.Fatal(err)
				}
			}
			proxy := testkit.CutCommitACK(t, node.RuntimeDSN, stage.statement)
			connection, err := pgx.Connect(ctx, proxy.DSN)
			if err != nil {
				t.Fatal(err)
			}
			defer connection.Close(context.Background())
			uncertain := &postgres.Store{Pool: connection, Epoch: sql.Epoch}
			proxy.Arm()
			switch stage.name {
			case "claim":
				var result *storage.InventoryPage
				result, err = uncertain.ClaimInventory(ctx, "OBJECTS")
				if result != nil {
					t.Fatal("uncertain claim leaked a page")
				}
			case "manifest":
				err = uncertain.StoreInventoryPage(ctx, page, items, "opaque-next")
			case "item":
				err = uncertain.AdvanceInventoryItem(ctx, page)
			case "page":
				err = uncertain.AdvanceInventory(ctx, page, "opaque-next")
			}
			if fault.Code(err) != "dependency_unavailable" {
				t.Fatal("lost COMMIT was reported as success", err)
			}
			select {
			case <-proxy.Dropped:
			default:
				t.Fatal("real COMMIT response was not cut")
			}
			if stage.name != "page" {
				expire()
			}
			recovered := claim()
			switch stage.name {
			case "claim":
				if recovered.Loaded || recovered.Cursor != "" || recovered.Position != 0 {
					t.Fatal("claim invented progress", recovered)
				}
			case "manifest":
				if !recovered.Loaded || recovered.Position != 0 || !reflect.DeepEqual(recovered.Items, items) || recovered.Next != "opaque-next" {
					t.Fatal("manifest lost", recovered)
				}
			case "item":
				if !recovered.Loaded || recovered.Position != 1 || !reflect.DeepEqual(recovered.Items, items) {
					t.Fatal("acknowledged item lost", recovered)
				}
				if err := store.AdvanceInventory(ctx, recovered, "opaque-next"); err != nil {
					t.Fatal(err)
				}
			case "page":
				if recovered.Loaded || recovered.Position != 0 || recovered.Cursor != "opaque-next" {
					t.Fatal("completed page repeated", recovered)
				}
			}
		})
	}
}
