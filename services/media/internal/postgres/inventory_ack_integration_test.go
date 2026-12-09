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
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func TestMediaInventoryCommitResponseLoss(t *testing.T) {
	ctx := t.Context()
	sql := testkit.SQLShards(t, "mp_media_repairs")
	node := sql.Nodes[0]
	catalog, router := mediaRouterWithLimit(t, sql, 4)
	dsns := map[string]string{}
	for _, node := range sql.Nodes {
		if err := migrations.Apply(ctx, node.MigrationDSN); err != nil {
			t.Fatal(err)
		}
		if err := shards.Initialize(ctx, node.MigrationDSN, catalog, node.ID); err != nil {
			t.Fatal(err)
		}
		dsns[node.ID] = node.MigrationDSN
	}
	if err := shards.InitializeControl(ctx, catalog, dsns, func(context.Context, pgx.Tx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	admin, err := pgx.Connect(ctx, node.AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	store, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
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
			changed := sql
			changed.Nodes = append([]testkit.SQLShardNode(nil), sql.Nodes...)
			changed.Nodes[0].RuntimeDSN = proxy.DSN
			_, cutRouter := mediaRouterWithLimit(t, changed, 4)
			uncertain, err := postgres.NewRoutedRepository(cutRouter)
			if err != nil {
				t.Fatal(err)
			}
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
	foreign, err := pgx.Connect(ctx, sql.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer foreign.Close(context.Background())
	var count int
	if err := foreign.QueryRow(ctx, `SELECT count(*) FROM app.inventory_cursors`).Scan(&count); err != nil || count != 0 {
		t.Fatal("control progress written to owner primary", count, err)
	}
	if _, err := foreign.Exec(ctx, `INSERT INTO app.inventory_cursors(kind,cursor,recovery_epoch) VALUES('OBJECTS','retained-foreign-copy',$1)`, sql.Epoch); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, `UPDATE runtime.control_placement SET ready=false WHERE singleton`); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := admin.Exec(context.Background(), `UPDATE runtime.control_placement SET ready=true WHERE singleton`); err != nil {
			t.Error(err)
		}
	}()
	if result, err := store.ClaimInventory(ctx, "MULTIPARTS"); fault.Code(err) != "dependency_unavailable" || result != nil {
		t.Fatal("unready control granted an inventory lease", result, err)
	}
}

func TestMediaInventoryControlWithUnavailablePrimary(t *testing.T) {
	ctx := t.Context()
	fixture := testkit.SQLShards(t, "mp_media_repairs")
	_, router := mediaRouterWithLimit(t, fixture, 4)
	repository, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := repository.ClaimInventory(ctx, "OBJECTS"); fault.Code(err) != "dependency_unavailable" || result != nil {
		t.Fatal("unavailable control fell back to owner primary", result, err)
	}
	db, err := pgx.Connect(ctx, fixture.Nodes[1].RuntimeDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	var untouched bool
	if err := db.QueryRow(ctx, `SELECT cursor='retained-foreign-copy' AND lease_token IS NULL AND pending_page IS NULL
        FROM app.inventory_cursors WHERE kind='OBJECTS'`).Scan(&untouched); err != nil || !untouched {
		t.Fatal("foreign cursor used during control outage", untouched, err)
	}
}
