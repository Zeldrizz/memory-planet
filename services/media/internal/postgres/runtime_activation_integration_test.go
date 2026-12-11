//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/events"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func mediaStrictRouter(t *testing.T, fixture testkit.SQLShardFixture) (*shards.Catalog, *shards.Router) {
	t.Helper()
	return mediaRouterWithOptions(t, fixture, func(catalog *shards.Catalog) shards.Options {
		guard, err := postgres.RuntimeGuard(catalog)
		if err != nil {
			t.Fatal(err)
		}
		o := shards.DefaultOptions()
		o.TransactionGuard = guard
		return o
	})
}

func TestMediaRuntimeActivation(t *testing.T) {
	ctx := t.Context()
	sql := testkit.SQLShards(t, "mp_media_runtime")
	catalog, strict := mediaStrictRouter(t, sql)
	_, legacy := mediaRouterWithLimit(t, sql, 4)
	dsns := map[string]string{}
	admins := []*pgx.Conn{}
	for _, node := range sql.Nodes {
		if err := migrations.Apply(ctx, node.MigrationDSN); err != nil {
			t.Fatal(err)
		}
		if err := shards.Initialize(ctx, node.MigrationDSN, catalog, node.ID); err != nil {
			t.Fatal(err)
		}
		admin, err := pgx.Connect(ctx, node.AdminDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = admin.Close(context.Background()) })
		admins = append(admins, admin)
		dsns[node.ID] = node.MigrationDSN
	}
	a, b := mediaOwner(t, catalog, "shard-a"), mediaOwner(t, catalog, "shard-b")
	base, err := postgres.NewRoutedRepository(legacy)
	if err != nil {
		t.Fatal(err)
	}
	live, err := postgres.NewRoutedRepository(strict)
	if err != nil {
		t.Fatal(err)
	}
	absent := func() {
		t.Helper()
		for _, db := range admins {
			var n int
			if err := db.QueryRow(ctx, `SELECT count(*) FROM app.media_runtime_genesis`).Scan(&n); err != nil || n != 0 {
				t.Fatal("partial prerequisites activated runtime", n, err)
			}
		}
	}

	t.Run("every_ordinary_routing_entry_rejects_an_unsealed_primary", func(t *testing.T) {
		route, _ := catalog.Owner(b)
		for _, kind := range []string{"owner", "owners", "bucket", "shard", "control"} {
			called := false
			fn := func(context.Context, pgx.Tx) error { called = true; return nil }
			var err error
			switch kind {
			case "owner":
				err = strict.WithOwner(ctx, b, func(c context.Context, tx pgx.Tx, _ shards.Route) error { return fn(c, tx) })
			case "owners":
				err = strict.WithOwners(ctx, []string{b}, fn)
			case "bucket":
				err = strict.WithBucket(ctx, route.Bucket, func(c context.Context, tx pgx.Tx, _ shards.Route) error { return fn(c, tx) })
			case "shard":
				err = strict.WithShard(ctx, "shard-b", fn)
			case "control":
				err = strict.WithControl(ctx, fn)
			}
			if !errors.Is(err, shards.ErrRouteUnavailable) || called {
				t.Fatal("guarded routing callback ran before activation", kind, called, err)
			}
		}
	})

	t.Run("lost_epoch_binding_commit_creates_no_runtime_proof", func(t *testing.T) {
		proxy := testkit.CutCommitACK(t, sql.Nodes[0].MigrationDSN, "UPDATE app.runtime_control SET recovery_epoch")
		changed := map[string]string{}
		for id, dsn := range dsns {
			changed[id] = dsn
		}
		changed[sql.Nodes[0].ID] = proxy.DSN
		proxy.Arm()
		if err := postgres.InitializeRuntime(ctx, catalog, changed); err == nil {
			t.Fatal("uncertain epoch adoption reported success")
		}
		select {
		case <-proxy.Dropped:
		default:
			t.Fatal("epoch COMMIT response was not cut")
		}
		var bound bool
		if err := admins[0].QueryRow(ctx, `SELECT recovery_epoch=$1 FROM app.runtime_control WHERE singleton`, sql.Epoch).Scan(&bound); err != nil || !bound {
			t.Fatal("confirmed epoch binding lost", bound, err)
		}
		absent()
	})

	if err := postgres.InitializeRuntime(ctx, catalog, dsns); err == nil {
		t.Fatal("missing features activated runtime")
	}
	absent()
	if err := postgres.InitializeArchiveCapacity(ctx, catalog, dsns, 512); err != nil {
		t.Fatal(err)
	}
	if err := postgres.InitializeRuntime(ctx, catalog, dsns); err == nil {
		t.Fatal("missing policy activated runtime")
	}
	absent()
	if err := postgres.InitializeQuotaPolicy(ctx, catalog, dsns); err != nil {
		t.Fatal(err)
	}
	if err := postgres.InitializeRuntime(ctx, catalog, dsns); err == nil {
		t.Fatal("missing coordinator activated runtime")
	}
	absent()
	if err := postgres.InitializeQuotaCoordinator(ctx, catalog, dsns); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{a, b} {
		status := mediaStatus(id)
		if err := base.Provision(ctx, provisionMediaFixture(status, sql.Epoch), status); err != nil {
			t.Fatal(err)
		}
	}
	var before, after []byte
	if err := admins[1].QueryRow(ctx, `SELECT jsonb_agg(to_jsonb(q) ORDER BY owner_id) FROM app.storage_accounts q`).Scan(&before); err != nil {
		t.Fatal(err)
	}

	t.Run("partial_local_seal_survives_unknown_commit_without_default_fallback", func(t *testing.T) {
		proxy := testkit.CutCommitACK(t, sql.Nodes[1].MigrationDSN, "INSERT INTO app.media_runtime_genesis")
		changed := map[string]string{}
		for id, dsn := range dsns {
			changed[id] = dsn
		}
		changed[sql.Nodes[1].ID] = proxy.DSN
		proxy.Arm()
		if err := postgres.InitializeRuntime(ctx, catalog, changed); err == nil {
			t.Fatal("unknown activation COMMIT reported success")
		}
		select {
		case <-proxy.Dropped:
		default:
			t.Fatal("local activation COMMIT response not cut")
		}
		var aCount, bCount int
		if err := admins[0].QueryRow(ctx, `SELECT count(*) FROM app.media_runtime_genesis`).Scan(&aCount); err != nil {
			t.Fatal(err)
		}
		if err := admins[1].QueryRow(ctx, `SELECT count(*) FROM app.media_runtime_genesis`).Scan(&bCount); err != nil || aCount != 0 || bCount != 1 {
			t.Fatal("partial activation receipt lost or control activated early", aCount, bCount, err)
		}
		called := false
		if err := strict.WithOwner(ctx, b, func(context.Context, pgx.Tx, shards.Route) error { called = true; return nil }); err != nil || !called {
			t.Fatal("verified healthy local seal unavailable", called, err)
		}
		if err := strict.WithOwner(ctx, a, func(context.Context, pgx.Tx, shards.Route) error {
			t.Error("unsealed control owner callback ran")
			return nil
		}); !errors.Is(err, shards.ErrRouteUnavailable) {
			t.Fatal("unsealed primary bypassed guard", err)
		}
	})
	for range 2 {
		if err := postgres.InitializeRuntime(ctx, catalog, dsns); err != nil {
			t.Fatal(err)
		}
	}
	if err := admins[1].QueryRow(ctx, `SELECT jsonb_agg(to_jsonb(q) ORDER BY owner_id) FROM app.storage_accounts q`).Scan(&after); err != nil || !bytes.Equal(before, after) {
		t.Fatal("activation changed retained accounts", err)
	}

	t.Run("repeat_initializer_does_not_upgrade_live_owner_identity_lock", func(t *testing.T) {
		entered, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
		go func() {
			done <- strict.WithOwner(ctx, b, func(context.Context, pgx.Tx, shards.Route) error { close(entered); <-release; return nil })
		}()
		<-entered
		defer func() {
			close(release)
			if err := <-done; err != nil {
				t.Error(err)
			}
		}()
		check, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		if err := postgres.InitializeRuntime(check, catalog, dsns); err != nil {
			t.Fatal("repeat activation blocked an existing owner root", err)
		}
	})

	t.Run("runtime_cannot_write_activation_or_enter_a_wrong_catalogue", func(t *testing.T) {
		db, err := pgx.Connect(ctx, sql.Nodes[1].RuntimeDSN)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close(context.Background())
		for _, query := range []string{`DELETE FROM app.media_runtime_genesis`, `UPDATE app.media_runtime_genesis SET map_version=map_version`, `INSERT INTO app.media_runtime_genesis(singleton) VALUES(true)`} {
			_, err := db.Exec(ctx, query)
			var pg *pgconn.PgError
			if !errors.As(err, &pg) || pg.Code != "42501" {
				t.Fatal("runtime can alter deployment proof", err)
			}
		}
		if err := strict.WithOwner(ctx, b, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
			digest := catalog.ControlCommitment()
			_, err := tx.Exec(ctx, `SELECT app.require_media_runtime($1,$2,$3,$4,$5)`, "shard-b", catalog.ControlShard(), catalog.Epoch(), catalog.Version()+1, digest[:])
			return err
		}); err == nil {
			t.Fatal("wrong catalogue version accepted")
		}
	})

	t.Run("sealed_primary_rejects_missing_policy_instead_of_legacy_quota", func(t *testing.T) {
		var seed []byte
		if err := admins[1].QueryRow(ctx, `SELECT to_jsonb(g) FROM app.quota_policy_genesis g WHERE singleton`).Scan(&seed); err != nil {
			t.Fatal(err)
		}
		if _, err := admins[1].Exec(ctx, `ALTER TABLE app.quota_policy_genesis DISABLE TRIGGER quota_policy_genesis_binding;DELETE FROM app.quota_policy_genesis;ALTER TABLE app.quota_policy_genesis ENABLE TRIGGER quota_policy_genesis_binding`); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if _, err := admins[1].Exec(context.Background(), `INSERT INTO app.quota_policy_genesis SELECT * FROM jsonb_populate_record(NULL::app.quota_policy_genesis,$1::jsonb)`, seed); err != nil {
				t.Error(err)
			}
		}()
		if value, err := live.Quotas(ctx, []string{b}); err == nil || value != nil {
			t.Fatal("legacy default used after genesis loss", value, err)
		}
		outbox, err := events.NewRoutedOutbox(strict)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := outbox.Claim(ctx); !errors.Is(err, shards.ErrRouteUnavailable) {
			t.Fatal("technical outbox bypassed local activation", err)
		}
	})

	t.Run("guard_does_not_create_shared_lock_upgrades_for_mutable_control_counters", func(t *testing.T) {
		requests := []string{uuid.NewString(), uuid.NewString()}
		var workers sync.WaitGroup
		failures := make(chan error, len(requests))
		for range requests {
			q := archiveRequest(&postgres.Store{Epoch: sql.Epoch}, mediaStatus(b), 128)
			workers.Go(func() { _, err := live.ReserveArchive(ctx, q, mediaStatus(b)); failures <- err })
		}
		workers.Wait()
		for range requests {
			if err := <-failures; err != nil {
				t.Fatal("activation guard deadlocked a control counter mutation", err)
			}
		}
		if err := postgres.InitializeRuntime(ctx, catalog, dsns); err != nil {
			t.Fatal("repeat activation lost a valid live ledger", err)
		}
	})
	t.Log("Media runtime activation verified on both TLS primaries with local proofs, partial/unknown COMMIT recovery, policy-loss rejection and concurrent control effects; actual API/worker wiring remains separate")
}

func TestMediaRuntimeWithUnavailableControl(t *testing.T) {
	ctx := t.Context()
	fixture := testkit.SQLShards(t, "mp_media_runtime")
	catalog, router := mediaStrictRouter(t, fixture)
	r, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	owner := mediaOwner(t, catalog, "shard-b")
	status := mediaStatus(owner)
	if err := r.Provision(ctx, provisionMediaFixture(status, fixture.Epoch), status); err != nil {
		t.Fatal("local activation depended on control availability", err)
	}
	if values, err := r.Quotas(ctx, []string{owner}); err != nil || len(values) != 1 {
		t.Fatal("healthy owner read", values, err)
	}
	if _, err := r.StoragePolicy(ctx); err == nil {
		t.Fatal("unavailable control silently fell back")
	}
	if err := router.CheckOpen(ctx); err != nil {
		t.Fatal("unrelated primary disabled process readiness", err)
	}
}
