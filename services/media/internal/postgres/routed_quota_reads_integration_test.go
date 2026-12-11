//go:build integration

package postgres_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

const quotaOwnerA = "00000000-0000-4000-8000-000000000002"
const quotaOwnerB = "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"

func TestRoutedMediaQuotas(t *testing.T) {
	ctx := t.Context()
	sql := testkit.SQLShards(t, "mp_media_quotas")
	catalog, router := mediaRouter(t, sql)
	repository, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	admins := []*pgx.Conn{}
	dsns := map[string]string{}
	for _, node := range sql.Nodes {
		if err := migrations.Apply(ctx, node.MigrationDSN); err != nil {
			t.Fatal(err)
		}
		if err := shards.Initialize(ctx, node.MigrationDSN, catalog, node.ID); err != nil {
			t.Fatal(err)
		}
		db, err := pgx.Connect(ctx, node.AdminDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close(context.Background()) })
		admins = append(admins, db)
		dsns[node.ID] = node.MigrationDSN
	}
	// This isolated database has policy genesis from the real service migration.
	// The test activates that control data, not an empty archive ledger.
	if err := shards.InitializeControl(ctx, catalog, dsns, func(ctx context.Context, tx pgx.Tx) error {
		var version int64
		return tx.QueryRow(ctx, `SELECT version FROM app.storage_policy WHERE singleton FOR UPDATE`).Scan(&version)
	}); err != nil {
		t.Fatal(err)
	}

	if route, _ := catalog.Owner(quotaOwnerA); route.ShardID != "shard-a" {
		t.Fatal(route)
	}
	if route, _ := catalog.Owner(quotaOwnerB); route.ShardID != "shard-b" {
		t.Fatal(route)
	}
	coLocated, secret := mediaOwner(t, catalog, "shard-b"), mediaOwner(t, catalog, "shard-b")
	owners := []string{quotaOwnerA, quotaOwnerB, coLocated, secret}
	expected := map[string]wire.Quota{}
	for index, owner := range owners {
		status := mediaStatus(owner)
		if err := repository.Provision(ctx, provisionMediaFixture(status, sql.Epoch), status); err != nil {
			t.Fatal(err)
		}
		route, _ := catalog.Owner(owner)
		node := 0
		if route.ShardID == "shard-b" {
			node = 1
		}
		q := wire.Quota{OwnerID: owner, LimitBytes: int64(1024 + index), CommittedBytes: int64(11 + index), ReservedBytes: int64(21 + index), Version: int64(31 + index)}
		if _, err := admins[node].Exec(ctx, `UPDATE app.storage_accounts SET limit_bytes=$2,override_bytes=$2,
            committed_bytes=$3,reserved_bytes=$4,version=$5 WHERE owner_id=$1`, owner, q.LimitBytes, q.CommittedBytes, q.ReservedBytes, q.Version); err != nil {
			t.Fatal(err)
		}
		expected[owner] = q
	}
	// A retained foreign copy must not replace the authoritative owner shard.
	status := mediaStatus(quotaOwnerB)
	stale := &postgres.Store{Pool: admins[0], Epoch: sql.Epoch}
	if err := stale.Provision(ctx, provisionMediaFixture(status, sql.Epoch), status); err != nil {
		t.Fatal(err)
	}
	if _, err := admins[0].Exec(ctx, `UPDATE app.storage_accounts SET limit_bytes=99999 WHERE owner_id=$1`, quotaOwnerB); err != nil {
		t.Fatal(err)
	}
	if _, err := admins[0].Exec(ctx, `UPDATE app.storage_policy SET default_limit_bytes=4096,version=7 WHERE singleton`); err != nil {
		t.Fatal(err)
	}
	if _, err := admins[1].Exec(ctx, `UPDATE app.storage_policy SET default_limit_bytes=8192,version=9 WHERE singleton`); err != nil {
		t.Fatal(err)
	}

	t.Run("mixed_primary_batch_is_sorted_deduplicated_and_owner_filtered", func(t *testing.T) {
		ids := []string{coLocated, quotaOwnerB, quotaOwnerA, quotaOwnerB}
		before := slices.Clone(ids)
		out, err := repository.Quotas(ctx, ids)
		if err != nil || len(out) != 3 || !slices.Equal(ids, before) {
			t.Fatal(out, err)
		}
		for i, item := range out {
			if item != expected[item.OwnerID] || item.OwnerID == secret || (i > 0 && out[i-1].OwnerID >= item.OwnerID) {
				t.Fatal("unexpected quota row", item)
			}
		}
		// Requesting one co-located owner must not return another owner's row.
		one, err := repository.Quotas(ctx, []string{coLocated})
		if err != nil || len(one) != 1 || one[0] != expected[coLocated] {
			t.Fatal(one, err)
		}
	})
	t.Run("absent_accounts_are_distinct_from_unavailable_storage", func(t *testing.T) {
		missing := mediaOwner(t, catalog, "shard-b")
		out, err := repository.Quotas(ctx, []string{missing})
		if err != nil || out == nil || len(out) != 0 {
			t.Fatal(out, err)
		}
		out, err = repository.Quotas(ctx, []string{missing, quotaOwnerA})
		if err != nil || len(out) != 1 || out[0] != expected[quotaOwnerA] {
			t.Fatal(out, err)
		}
		out, err = repository.Quotas(ctx, slices.Repeat([]string{quotaOwnerB}, 50))
		if err != nil || len(out) != 1 || out[0] != expected[quotaOwnerB] {
			t.Fatal(out, err)
		}
	})
	t.Run("global_policy_uses_only_the_pinned_control_primary", func(t *testing.T) {
		out, err := repository.StoragePolicy(ctx)
		if err != nil || out != (wire.Policy{DefaultLimitBytes: 4096, Version: 7}) {
			t.Fatal(out, err)
		}
	})
	t.Run("a_fenced_bucket_discards_earlier_primary_results", func(t *testing.T) {
		route, _ := catalog.Owner(quotaOwnerB)
		if _, err := admins[1].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if _, err := admins[1].Exec(ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, route.Bucket); err != nil {
				t.Error(err)
			}
		}()
		out, err := repository.Quotas(ctx, []string{quotaOwnerA, quotaOwnerB})
		if fault.Code(err) != "dependency_unavailable" || out != nil {
			t.Fatal("partial rows escaped a fenced batch", out, err)
		}
		out, err = repository.Quotas(ctx, []string{quotaOwnerA})
		if err != nil || len(out) != 1 || out[0] != expected[quotaOwnerA] {
			t.Fatal(out, err)
		}
	})
	t.Run("outer_commit_ack_loss_discards_unconfirmed_results", func(t *testing.T) {
		for _, name := range []string{"last-owner-primary", "control-policy"} {
			t.Run(name, func(t *testing.T) {
				node, statement := 1, "SELECT owner_id::text,limit_bytes,committed_bytes"
				if name == "control-policy" {
					node, statement = 0, "SELECT default_limit_bytes,version FROM app.storage_policy"
				}
				proxy := testkit.CutCommitACK(t, sql.Nodes[node].RuntimeDSN, statement)
				source := sql
				source.Nodes = slices.Clone(sql.Nodes)
				source.Nodes[node].RuntimeDSN = proxy.DSN
				_, candidateRouter := mediaRouter(t, source)
				candidate, err := postgres.NewRoutedRepository(candidateRouter)
				if err != nil {
					t.Fatal(err)
				}
				proxy.Arm()
				if name == "control-policy" {
					out, err := candidate.StoragePolicy(ctx)
					if fault.Code(err) != "dependency_unavailable" || out != (wire.Policy{}) {
						t.Fatal(out, err)
					}
				} else {
					out, err := candidate.Quotas(ctx, []string{quotaOwnerA, quotaOwnerB})
					if fault.Code(err) != "dependency_unavailable" || out != nil {
						t.Fatal("earlier private rows escaped failed final COMMIT", out, err)
					}
				}
				select {
				case <-proxy.Dropped:
				default:
					t.Fatal("expected actual committed backend response loss")
				}
				_, freshRouter := mediaRouter(t, sql)
				fresh, err := postgres.NewRoutedRepository(freshRouter)
				if err != nil {
					t.Fatal(err)
				}
				out, err := fresh.Quotas(ctx, []string{quotaOwnerA, quotaOwnerB})
				if err != nil || len(out) != 2 {
					t.Fatal(out, err)
				}
				for _, item := range out {
					if item != expected[item.OwnerID] {
						t.Fatal(item)
					}
				}
			})
		}
	})
	t.Run("cancelled_batch_has_no_rows", func(t *testing.T) {
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		out, err := repository.Quotas(cancelled, []string{quotaOwnerB})
		if fault.Code(err) != "dependency_unavailable" || out != nil {
			t.Fatal(out, err)
		}
	})
	t.Log("Quota reads use exact owners and bucket fences on both TLS primaries; missing accounts are omitted, required-shard/COMMIT failures expose no rows, control policy never falls back to an owner copy")
}

func TestMediaQuotasWithUnavailablePrimary(t *testing.T) {
	sql := testkit.SQLShards(t, "mp_media_quotas")
	_, router := mediaRouter(t, sql)
	repository, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	rows, err := repository.Quotas(t.Context(), []string{quotaOwnerB})
	if err != nil || len(rows) != 1 || rows[0].OwnerID != quotaOwnerB || rows[0].LimitBytes != 1025 {
		t.Fatal(rows, err)
	}
	t.Logf("Healthy B quota read completed with physical control A paused in %s", time.Since(started))
	out, err := repository.StoragePolicy(t.Context())
	if fault.Code(err) != "dependency_unavailable" || out != (wire.Policy{}) {
		t.Fatal("owner policy replaced unavailable control", out, err)
	}
	rows, err = repository.Quotas(t.Context(), []string{quotaOwnerB, quotaOwnerA})
	if fault.Code(err) != "dependency_unavailable" || rows != nil {
		t.Fatal("partial batch returned after primary failure", rows, err)
	}
	rows, err = repository.Quotas(t.Context(), []string{quotaOwnerB})
	if err != nil || len(rows) != 1 || rows[0].OwnerID != quotaOwnerB {
		t.Fatal("failed A exhausted healthy B pool", rows, err)
	}
}
