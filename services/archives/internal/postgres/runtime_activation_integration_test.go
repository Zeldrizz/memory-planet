//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/app"
	"memoryplanet/archives/internal/config"
	"memoryplanet/archives/internal/workflow"
	"memoryplanet/archives/migrations"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func archiveApp(t *testing.T, fixture testkit.SQLShardFixture) (*shards.Catalog, *app.Repositories) {
	t.Helper()
	catalog, path := archiveCatalog(t, fixture)
	cfg := config.Config{ShardCatalogFile: path, Epoch: fixture.Epoch, ShardOptions: shards.DefaultOptions()}
	cfg.ShardOptions.MaxConnsPerShard = 1
	// Even a callback that accepts everything cannot bypass the SDK fence.
	cfg.ShardOptions.TransactionGuard = func(context.Context, pgx.Tx, shards.Route) error { return nil }
	repositories, err := app.OpenRepositories(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(repositories.Router.Close)
	return catalog, repositories
}

func archiveRootRejected(t *testing.T, repositories *app.Repositories, owner string) {
	t.Helper()
	ctx := t.Context()
	route, err := repositories.Router.Catalog().Owner(owner)
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"owner", "owners", "bucket", "shard"} {
		called := false
		fn := func(context.Context, pgx.Tx) error { called = true; return nil }
		var err error
		switch kind {
		case "owner":
			err = repositories.Router.WithOwner(ctx, owner, func(c context.Context, tx pgx.Tx, _ shards.Route) error { return fn(c, tx) })
		case "owners":
			err = repositories.Router.WithOwners(ctx, []string{owner}, fn)
		case "bucket":
			err = repositories.Router.WithBucket(ctx, route.Bucket, func(c context.Context, tx pgx.Tx, _ shards.Route) error { return fn(c, tx) })
		case "shard":
			err = repositories.Router.WithShard(ctx, route.ShardID, fn)
		}
		if !errors.Is(err, shards.ErrRouteUnavailable) || called {
			t.Fatal("Archives callback escaped the placement/recovery fence", kind, called, err)
		}
	}
}

func TestArchivesRuntimeActivation(t *testing.T) {
	ctx := t.Context()
	fixture := testkit.SQLShards(t, "mp_archives_runtime")
	catalog, repositories := archiveApp(t, fixture)
	admins := make([]*pgx.Conn, len(fixture.Nodes))
	for i, node := range fixture.Nodes {
		if err := migrations.Apply(ctx, node.MigrationDSN); err != nil {
			t.Fatal(err)
		}
		db, err := pgx.Connect(ctx, node.AdminDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close(context.Background()) })
		admins[i] = db
	}
	a := archiveOwner(t, catalog, "shard-a")
	b := archiveStatus(archiveHealthyOwner)
	if route, err := catalog.Owner(b.ID); err != nil || route.ShardID != "shard-b" {
		t.Fatal("healthy owner fixture moved", err)
	}

	t.Run("ordinary_startup_never_initializes_placement_or_epoch", func(t *testing.T) {
		for _, status := range []string{a.ID, b.ID} {
			archiveRootRejected(t, repositories, status)
			digest := sha256.Sum256([]byte("must not create"))
			result, err := repositories.Owner.BeginExport(ctx, workflow.Command{OwnerID: status, Key: uuid.NewString(), Hash: digest[:]}, archiveStatus(status))
			if fault.Code(err) != "dependency_unavailable" || result.ID != "" {
				t.Fatal("uninitialized primary accepted work", result, err)
			}
		}
		for _, db := range admins {
			var untouched bool
			if err := db.QueryRow(ctx, `SELECT recovery_epoch IS NULL
                AND (SELECT count(*)=0 FROM runtime.shard_identity)
                AND (SELECT count(*)=0 FROM app.workflows)
                FROM app.runtime_control WHERE singleton`).Scan(&untouched); err != nil || !untouched {
				t.Fatal("runtime silently bootstrapped its database", untouched, err)
			}
		}
	})
	if err := shards.Initialize(ctx, fixture.Nodes[0].RuntimeDSN, catalog, "shard-a"); err == nil {
		t.Fatal("runtime credentials initialized a primary")
	}
	for range 2 {
		if err := shards.Initialize(ctx, fixture.Nodes[0].MigrationDSN, catalog, "shard-a"); err != nil {
			t.Fatal(err)
		}
	}
	recordA, _ := begin(t, repositories.Owner, a)
	archiveRootRejected(t, repositories, b.ID)
	if err := shards.Initialize(ctx, fixture.Nodes[1].MigrationDSN, catalog, "shard-b"); err != nil {
		t.Fatal(err)
	}
	recordB, _ := begin(t, repositories.Owner, b)

	t.Run("wrong_application_lineage_is_rejected_before_credentials", func(t *testing.T) {
		_, path := archiveCatalog(t, fixture)
		for _, cfg := range []config.Config{
			{ShardCatalogFile: path, Epoch: uuid.NewString(), ShardOptions: shards.DefaultOptions()},
			{ShardCatalogFile: path, Epoch: fixture.Epoch, DSN: fixture.Nodes[1].RuntimeDSN, ShardOptions: shards.DefaultOptions()},
		} {
			result, err := app.OpenRepositories(ctx, cfg)
			if err == nil || result != nil {
				t.Fatal("invalid application catalogue accepted", err)
			}
		}
	})

	for _, test := range []struct {
		name, change, undo string
		args               []any
	}{
		{"null_epoch", `UPDATE app.runtime_control SET recovery_epoch=NULL`, `UPDATE app.runtime_control SET recovery_epoch=$1`, []any{fixture.Epoch}},
		{"wrong_epoch", `UPDATE app.runtime_control SET recovery_epoch=gen_random_uuid()`, `UPDATE app.runtime_control SET recovery_epoch=$1`, []any{fixture.Epoch}},
		{"restore_required", `UPDATE app.runtime_control SET restore_required=true`, `UPDATE app.runtime_control SET restore_required=false`, nil},
		{"wrong_service", `UPDATE runtime.shard_identity SET service='media'`, `UPDATE runtime.shard_identity SET service='archives'`, nil},
		{"wrong_shard_epoch", `UPDATE runtime.shard_identity SET recovery_epoch=gen_random_uuid()`, `UPDATE runtime.shard_identity SET recovery_epoch=$1`, []any{fixture.Epoch}},
		{"frozen", `UPDATE runtime.recovery_barrier SET phase='FROZEN',epoch=1,recovery_set_id=gen_random_uuid()`, `UPDATE runtime.recovery_barrier SET phase='OPEN',epoch=0,recovery_set_id=NULL`, nil},
		{"restoring", `UPDATE runtime.recovery_barrier SET phase='RESTORING',epoch=1,recovery_set_id=gen_random_uuid()`, `UPDATE runtime.recovery_barrier SET phase='OPEN',epoch=0,recovery_set_id=NULL`, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := admins[0].Exec(ctx, test.change); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if _, err := admins[0].Exec(ctx, test.undo, test.args...); err != nil {
					t.Error(err)
				}
			}()
			archiveRootRejected(t, repositories, a.ID)
			value, err := repositories.Owner.Workflow(ctx, recordA.Reference())
			if fault.Code(err) != "dependency_unavailable" || value.ID != "" {
				t.Fatal("fenced Archives root exposed private data", value, err)
			}
			if value, err := repositories.Owner.Workflow(ctx, recordB.Reference()); err != nil || value.ID != recordB.ID {
				t.Fatal("unrelated fence blocked healthy primary", value.ID, err)
			}
			// NULL is a deliberate explicit-initialization case in the SDK;
			// only ordinary runtime operations are forbidden to bind it here.
			if test.name != "null_epoch" {
				if err := shards.Initialize(ctx, fixture.Nodes[0].MigrationDSN, catalog, "shard-a"); err == nil {
					t.Fatal("bootstrap repaired an incompatible live fence")
				}
			}
		})
	}
	t.Run("bucket_fence_does_not_disclose_a_workflow", func(t *testing.T) {
		route, _ := catalog.Owner(a.ID)
		if _, err := admins[0].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if _, err := admins[0].Exec(ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, route.Bucket); err != nil {
				t.Error(err)
			}
		}()
		result, err := repositories.Owner.Workflow(ctx, recordA.Reference())
		if fault.Code(err) != "dependency_unavailable" || result.ID != "" {
			t.Fatal("fenced bucket returned private state", result, err)
		}
	})
	t.Run("runtime_cannot_change_placement_or_freeze", func(t *testing.T) {
		runtime, err := pgx.Connect(ctx, fixture.Nodes[1].RuntimeDSN)
		if err != nil {
			t.Fatal(err)
		}
		defer runtime.Close(ctx)
		for _, statement := range []string{
			`UPDATE runtime.bucket_routes SET state='ACTIVE'`,
			`SELECT * FROM runtime.shard_identity`,
			`UPDATE runtime.recovery_barrier SET phase='OPEN'`,
		} {
			if _, err := runtime.Exec(ctx, statement); err == nil {
				t.Fatal("runtime changed protected metadata", statement)
			}
		}
	})
}

func TestArchivesRuntimeWithUnavailablePrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_archives_runtime")
	_, repositories := archiveApp(t, fixture)
	db, err := pgx.Connect(t.Context(), fixture.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(t.Context())
	var id string
	if err := db.QueryRow(t.Context(), `SELECT id::text FROM app.workflows WHERE owner_id=$1`, archiveHealthyOwner).Scan(&id); err != nil {
		t.Fatal(err)
	}
	result, err := repositories.Owner.Workflow(t.Context(), workflow.Reference{OwnerID: archiveHealthyOwner, ID: id})
	if err != nil || result.ID != id {
		t.Fatal("actual factory depends on an unrelated primary", result, err)
	}
	if err := repositories.Router.CheckOpen(t.Context()); err != nil {
		t.Fatal("local readiness requires unrelated SQL", err)
	}
}
