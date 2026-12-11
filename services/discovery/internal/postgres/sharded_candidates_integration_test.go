//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	wire "memoryplanet/contracts/discovery"
	"memoryplanet/discovery/internal/postgres"
	"memoryplanet/discovery/migrations"
	"memoryplanet/platform/database"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func routedProjectionFixture(t *testing.T, databaseName string, options ...shards.Options) (testkit.SQLShardFixture, *shards.Router, []*postgres.Store, []*pgx.Conn) {
	t.Helper()
	fixture := testkit.SQLShards(t, databaseName)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	directory := t.TempDir()
	spec := shards.Spec{Format: 1, MapVersion: 1, Service: "discovery", RecoveryEpoch: fixture.Epoch,
		Shards:     []shards.Endpoint{{ID: "shard-a", DSNFile: "a.dsn"}, {ID: "shard-b", DSNFile: "b.dsn"}},
		Placements: []shards.Placement{{First: 0, Last: 2047, ShardID: "shard-a", Generation: 1}, {First: 2048, Last: 4095, ShardID: "shard-b", Generation: 1}}}
	catalog, err := shards.NewCatalog(spec)
	if err != nil {
		t.Fatal(err)
	}
	stores := []*postgres.Store{}
	admins := []*pgx.Conn{}
	for index, node := range fixture.Nodes {
		preflight, err := pgx.Connect(ctx, node.MigrationDSN)
		if err != nil {
			var connection *pgconn.ConnectError
			if errors.As(err, &connection) {
				t.Fatalf("migration TLS/authentication preflight: %v", errors.Unwrap(connection))
			}
			t.Fatalf("migration preflight failed (%T)", err)
		}
		_ = preflight.Close(ctx)
		if err := migrations.Apply(ctx, node.MigrationDSN); err != nil {
			t.Fatal("Discovery migration failed", err)
		}
		if err := shards.Initialize(ctx, node.MigrationDSN, catalog, node.ID); err != nil {
			t.Fatal("Discovery shard bootstrap failed", err)
		}
		// A second run verifies immutable DDL and the exhaustive runtime ACL policy.
		if err := migrations.Apply(ctx, node.MigrationDSN); err != nil {
			t.Fatal("Discovery migration replay failed", err)
		}
		pool, err := database.Open(ctx, node.RuntimeDSN, "sharded-discovery-test", 2)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		stores = append(stores, &postgres.Store{Pool: pool, Epoch: fixture.Epoch})
		admin, err := pgx.Connect(ctx, node.AdminDSN)
		if err != nil {
			t.Fatal("fixture operator unavailable")
		}
		t.Cleanup(func() { _ = admin.Close(context.Background()) })
		admins = append(admins, admin)
		if err := os.WriteFile(filepath.Join(directory, []string{"a.dsn", "b.dsn"}[index]), []byte(node.RuntimeDSN), 0600); err != nil {
			t.Fatal(err)
		}
		if err := stores[index].InTx(ctx, func(tx pgx.Tx) error { return migrations.VerifyRuntimePermissions(ctx, tx) }); err != nil {
			t.Fatal("runtime policy failed", err)
		}
	}
	configuration := shards.DefaultOptions()
	if len(options) > 0 {
		configuration = options[0]
	}
	router, err := shards.Open(ctx, catalog, directory, configuration)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(router.Close)
	return fixture, router, stores, admins
}

func TestRoutedCandidateProjection(t *testing.T) {
	_, router, stores, admins := routedProjectionFixture(t, "mp_discovery")
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	source, err := postgres.NewRoutedCandidates(router)
	if err != nil {
		t.Fatal(err)
	}
	owners := []string{"00000000-0000-0000-0000-000000000001", "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"}
	points := []wire.Point{{ID: uuid.NewString(), Longitude: 69.25, Latitude: 41.31}, {ID: uuid.NewString(), Longitude: 70, Latitude: 42}}
	for index, owner := range owners {
		schedule(t, stores[index], owner, 1, 4)
		build, err := stores[index].ClaimBuild(ctx)
		if err != nil {
			t.Fatal(err)
		}
		query := candidateQuery(stores[index], owner, 4)
		if err := stores[index].ApplyPage(ctx, build, wire.SnapshotPage{Revision: query.Revision, Items: []wire.Point{points[index]}}); err != nil {
			t.Fatal(err)
		}
		out, err := source.Candidates(ctx, query)
		if err != nil || !out.ValidFor(query.Revision) || len(out.IDs) != 1 || out.IDs[0] != points[index].ID {
			t.Fatal("wrong owner projection shard", out, err)
		}
	}
	query := candidateQuery(stores[0], owners[0], 4)
	query.RecoveryEpoch = uuid.NewString()
	if _, err := source.Candidates(ctx, query); fault.Code(err) != "validation_failed" {
		t.Fatal("foreign epoch accepted", err)
	}
	query = candidateQuery(stores[0], owners[0], 5)
	if out, err := source.Candidates(ctx, query); err != nil || out.Complete || len(out.IDs) != 0 {
		t.Fatal("absent revision scanned another shard or became complete", out, err)
	}
	if _, err := admins[0].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=1987`); err != nil {
		t.Fatal(err)
	}
	query = candidateQuery(stores[0], owners[0], 4)
	if _, err := source.Candidates(ctx, query); fault.Code(err) != "dependency_unavailable" {
		t.Fatal("fenced candidate route remained readable", err)
	}
	if out, err := source.Candidates(ctx, candidateQuery(stores[1], owners[1], 4)); err != nil || !out.Complete {
		t.Fatal("unrelated owner affected by bucket fence", out, err)
	}
	t.Log("Real immutable Discovery migrations, runtime ACLs, owner projections and stale-route fences passed on two separate TLS primaries")
}
