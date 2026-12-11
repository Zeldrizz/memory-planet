//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/discovery"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/discovery/internal/postgres"
	"memoryplanet/discovery/internal/projector"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

func claimRouted(t *testing.T, repository *postgres.RoutedRepository) projector.Build {
	t.Helper()
	for range shards.BucketCount/64 + 2 {
		build, err := repository.ClaimBuild(t.Context())
		if errors.Is(err, projector.ErrIdle) {
			continue
		}
		if err != nil {
			t.Fatal("routed claim", err)
		}
		return build
	}
	t.Fatal("pending owner not visited in a complete scheduler cycle")
	return projector.Build{}
}

func TestRoutedProjectionJobs(t *testing.T) {
	options := shards.DefaultOptions()
	options.MaxConnsPerShard = 1
	fixture, router, stores, admins := routedProjectionFixture(t, "mp_discovery_jobs", options)
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	repository, err := postgres.NewRoutedRepository(router, strings.Repeat("0", 64))
	if err != nil {
		t.Fatal(err)
	}
	second, err := postgres.NewRoutedRepository(router, strings.Repeat("0", 64))
	if err != nil {
		t.Fatal(err)
	}
	owners := []string{"00000000-0000-0000-0000-000000000001", "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"}
	page := wire.OwnersPage{Items: []wire.Revision{
		{OwnerID: owners[0], Generation: 1, Revision: 4, RecoveryEpoch: fixture.Epoch},
		{OwnerID: owners[1], Generation: 1, Revision: 4, RecoveryEpoch: fixture.Epoch},
	}}
	lease, err := repository.InventoryCursor(ctx)
	if err != nil || lease.ID == "" || lease.After != "" {
		t.Fatal("initial inventory lease", lease, err)
	}
	if _, err := second.InventoryCursor(ctx); !errors.Is(err, projector.ErrIdle) {
		t.Fatal("concurrent worker acquired active scan", err)
	}
	control := uuid.NewSHA1(uuid.NameSpaceOID, []byte("memoryplanet:discovery:inventory")).String()
	route, _ := router.Catalog().Owner(control)
	coordinator := 0
	if route.ShardID == "shard-b" {
		coordinator = 1
	}
	if _, err := admins[coordinator].Exec(ctx, `UPDATE app.inventory_cursor SET lease_until=now()-interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	current, err := second.InventoryCursor(ctx)
	if err != nil || current.ID == lease.ID {
		t.Fatal("expired scan not taken over", current, err)
	}
	if err := repository.InventoryPage(ctx, lease, page); !errors.Is(err, projector.ErrIdle) {
		t.Fatal("stale inventory lease accepted", err)
	}
	if _, err := admins[1].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=3448`); err != nil {
		t.Fatal(err)
	}
	if err := second.InventoryPage(ctx, current, page); fault.Code(err) != "dependency_unavailable" {
		t.Fatal("fenced inventory owner scheduled", err)
	}
	var retained string
	if err := admins[coordinator].QueryRow(ctx, `SELECT lease_id::text FROM app.inventory_cursor`).Scan(&retained); err != nil || retained != current.ID {
		t.Fatal("partial page advanced coordinator", retained, err)
	}
	if _, err := admins[1].Exec(ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=3448`); err != nil {
		t.Fatal(err)
	}
	if err := second.InventoryPage(ctx, current, page); err != nil {
		t.Fatal("partial page replay", err)
	}
	for index, owner := range owners {
		var revision int64
		if err := admins[index].QueryRow(ctx, `SELECT desired_revision FROM app.owner_segments WHERE owner_id=$1`, owner).Scan(&revision); err != nil || revision != 4 {
			t.Fatal("inventory selected wrong shard", index, revision, err)
		}
		var other int
		if err := admins[1-index].QueryRow(ctx, `SELECT count(*) FROM app.owner_segments WHERE owner_id=$1`, owner).Scan(&other); err != nil || other != 0 {
			t.Fatal("cross-shard projection appeared", index, other, err)
		}
	}
	if _, err := repository.InventoryCursor(ctx); !errors.Is(err, projector.ErrIdle) {
		t.Fatal("finished scan ignored cooldown", err)
	}

	builds := map[string]projector.Build{}
	for range 2 {
		build := claimRouted(t, repository)
		builds[build.OwnerID] = build
	}
	if len(builds) != 2 {
		t.Fatal("one shard starved another", builds)
	}
	old := builds[owners[0]]
	if _, err := admins[0].Exec(ctx, `UPDATE app.owner_segments SET lease_until=now()-interval '1 second' WHERE owner_id=$1`, owners[0]); err != nil {
		t.Fatal(err)
	}
	resumed := claimRouted(t, repository)
	if resumed.OwnerID != owners[0] || resumed.ID != old.ID || resumed.LeaseID == old.LeaseID {
		t.Fatal("snapshot lease lost checkpoint", resumed, old)
	}
	pointA := wire.Point{ID: uuid.NewString(), Longitude: 69.25, Latitude: 41.31}
	pointB := wire.Point{ID: uuid.NewString(), Longitude: 70, Latitude: 42}
	pageA := wire.SnapshotPage{Revision: page.Items[0], Items: []wire.Point{pointA}, Next: pointA.ID}
	if err := repository.ApplyPage(ctx, old, pageA); fault.Code(err) != "version_conflict" {
		t.Fatal("expired lease changed projection", err)
	}
	if _, err := admins[0].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=1987`); err != nil {
		t.Fatal(err)
	}
	if err := repository.ApplyPage(ctx, resumed, pageA); fault.Code(err) != "dependency_unavailable" {
		t.Fatal("moved bucket accepted old worker", err)
	}
	neighbor := "123e4567-e89b-12d3-a456-426614174000" // bucket 518, same primary A
	schedule(t, stores[0], neighbor, 1, 2)
	head := claimRouted(t, repository)
	if head.OwnerID != neighbor {
		t.Fatal("fenced bucket starved a healthy bucket on the same primary", head)
	}
	if err := repository.ApplyPage(ctx, head, wire.SnapshotPage{Revision: wire.Revision{OwnerID: neighbor, Generation: 1, Revision: 2, RecoveryEpoch: fixture.Epoch}}); err != nil {
		t.Fatal(err)
	}
	if err := repository.ApplyPage(ctx, builds[owners[1]], wire.SnapshotPage{Revision: page.Items[1], Items: []wire.Point{pointB}}); err != nil {
		t.Fatal("unrelated build blocked", err)
	}
	if _, err := admins[0].Exec(ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=1987`); err != nil {
		t.Fatal(err)
	}
	if err := repository.ApplyPage(ctx, resumed, pageA); err != nil {
		t.Fatal(err)
	}
	if out, err := repository.Candidates(ctx, candidateQuery(stores[0], owners[0], 4)); err != nil || out.Complete {
		t.Fatal("partial routed build visible", out, err)
	}
	last := claimRouted(t, repository)
	if last.After != pointA.ID || last.ID != resumed.ID {
		t.Fatal("routed page checkpoint changed", last)
	}
	if err := repository.ApplyPage(ctx, last, wire.SnapshotPage{Revision: page.Items[0]}); err != nil {
		t.Fatal(err)
	}

	// Delta publication preserves the complete base build. A fresh unused build
	// with no candidate rows does not need a garbage-collection queue entry.
	schedule(t, stores[0], owners[0], 1, 5)
	deltaBuild := claimRouted(t, repository)
	if deltaBuild.BaseID == "" || deltaBuild.BaseRevision != 4 {
		t.Fatal("delta base missing", deltaBuild)
	}
	moved := pointA
	moved.Longitude = 72
	delta := wire.DeltaPage{Revision: wire.Revision{OwnerID: owners[0], Generation: 1, Revision: 5, RecoveryEpoch: fixture.Epoch}, FromRevision: 4, Complete: true, ChangedIDs: []string{pointA.ID}, Items: []wire.Point{moved}}
	if err := repository.ApplyDelta(ctx, deltaBuild, delta); err != nil {
		t.Fatal("routed delta", err)
	}
	if out, err := repository.Candidates(ctx, candidateQuery(stores[0], owners[0], 5)); err != nil || !out.Complete || len(out.IDs) != 1 || out.IDs[0] != pointA.ID {
		t.Fatal("delta not published", out, err)
	}

	// A failed partial rebuild queues its abandoned rows while retaining the
	// last complete build. Collection does not traverse unrelated live points.
	schedule(t, stores[0], owners[0], 1, 6)
	abandoned := claimRouted(t, repository)
	abandonedPoint := wire.Point{ID: uuid.NewString(), Longitude: 12, Latitude: 13}
	revision6 := wire.Revision{OwnerID: owners[0], Generation: 1, Revision: 6, RecoveryEpoch: fixture.Epoch}
	if err := repository.ApplyPage(ctx, abandoned, wire.SnapshotPage{Revision: revision6, Items: []wire.Point{abandonedPoint}, Next: abandonedPoint.ID}); err != nil {
		t.Fatal(err)
	}
	abandoned = claimRouted(t, repository)
	if err := repository.RetryBuild(ctx, abandoned, true); err != nil {
		t.Fatal(err)
	}
	if _, err := admins[0].Exec(ctx, `INSERT INTO app.projection_gc(owner_id,build_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, owners[0], deltaBuild.BaseID); err != nil {
		t.Fatal(err)
	}
	for range 2 * (shards.BucketCount/64 + 2) {
		if err := repository.CollectOldPoints(ctx); err != nil {
			t.Fatal("bounded GC", err)
		}
	}
	var visible, garbage int
	if err := admins[0].QueryRow(ctx, `SELECT count(*) FILTER(WHERE memory_id=$2),count(*) FILTER(WHERE memory_id=$3) FROM app.candidate_points WHERE owner_id=$1`, owners[0], pointA.ID, abandonedPoint.ID).Scan(&visible, &garbage); err != nil || visible != 1 || garbage != 0 {
		t.Fatal("GC removed live build or retained abandoned rows", visible, garbage, err)
	}

	// Account deletion is the same owner-routed operation used by the API.
	command := identity.DeleteCommand{OwnerID: owners[0], WorkflowID: uuid.NewString(), Generation: 2, RecoveryEpoch: fixture.Epoch}
	receipt, err := repository.DeleteAccount(ctx, command)
	if err != nil || !receipt.Fenced || !receipt.Complete {
		t.Fatal("routed deletion", receipt, err)
	}
	if err := repository.ApplyPage(ctx, abandoned, wire.SnapshotPage{Revision: revision6}); fault.Code(err) != "version_conflict" {
		t.Fatal("deleted owner revived by late page", err)
	}
	if out, err := repository.Candidates(ctx, candidateQuery(stores[1], owners[1], 4)); err != nil || !out.Complete || len(out.IDs) != 1 || out.IDs[0] != pointB.ID {
		t.Fatal("another owner affected by cleanup/deletion", out, err)
	}
	t.Log("Two real TLS primaries with one connection per shard: leased cross-shard inventory, partial-page replay, fair claims, stale leases, route fencing, delta publication, durable bounded GC and deletion isolation passed")
}
