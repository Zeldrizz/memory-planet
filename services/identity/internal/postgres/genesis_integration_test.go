//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"memoryplanet/identity/internal/bootstrap"
	"memoryplanet/identity/internal/postgres"
	"memoryplanet/identity/migrations"
	"memoryplanet/platform/database"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func unsealedIdentity(t *testing.T, name string) (registrationFixture, []bootstrap.Node) {
	t.Helper()
	fixture := testkit.SQLShards(t, name)
	catalog, router := identityRouter(t, fixture)
	ctx := t.Context()
	f := registrationFixture{ctx: ctx, catalog: catalog, router: router, epoch: fixture.Epoch}
	nodes := []bootstrap.Node{}
	for _, node := range fixture.Nodes {
		if err := migrations.Apply(ctx, node.MigrationDSN); err != nil {
			t.Fatal(err)
		}
		if err := shards.Initialize(ctx, node.MigrationDSN, catalog, node.ID); err != nil {
			t.Fatal(err)
		}
		conn, err := pgx.Connect(ctx, node.AdminDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
		f.admins = append(f.admins, conn)
		pool, err := database.Open(ctx, node.RuntimeDSN, "unsealed-fixture", 1)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		f.locals = append(f.locals, &postgres.Store{Pool: pool, Epoch: fixture.Epoch})
		nodes = append(nodes, bootstrap.Node{ID: node.ID, DSN: node.MigrationDSN})
	}
	var err error
	f.repo, err = postgres.NewRoutedRepository(router, routingKeys())
	if err != nil {
		t.Fatal(err)
	}
	return f, nodes
}

func TestIdentityGenesis(t *testing.T) {
	f, nodes := unsealedIdentity(t, "mp_identity_genesis")
	owner := accountAdminOwnerID(t, f, 0)
	called := false
	err := f.router.WithOwner(f.ctx, owner, func(context.Context, pgx.Tx, shards.Route) error { called = true; return nil })
	if err == nil || called {
		t.Fatal("unprepared route reached user SQL", err)
	}
	if _, err := f.locals[0].Pool.Exec(f.ctx, `SELECT runtime.require_unbootstrapped_bucket(0,'identity','shard-a',1,$1)`, f.epoch); err == nil {
		t.Fatal("runtime could bypass bootstrap guard")
	}
	if _, err := f.locals[0].Pool.Exec(f.ctx, `UPDATE runtime.identity_bootstrap SET state='READY'`); err == nil {
		t.Fatal("runtime could forge bootstrap readiness")
	}
	first, err := bootstrap.Genesis(f.ctx, f.catalog, nodes)
	if err != nil || first.ID == "" || first.Shards != 2 {
		t.Fatal(first, err)
	}
	for _, db := range f.admins {
		var ready bool
		if err := db.QueryRow(f.ctx, `SELECT state='READY' AND bootstrap_id=$1 AND protocol=1 FROM runtime.identity_bootstrap WHERE recovery_epoch=$2`, first.ID, f.epoch).Scan(&ready); err != nil || !ready {
			t.Fatal("missing committed readiness", ready, err)
		}
	}
	user, _ := accountAdminOwner(t, f, 0, false)
	second, err := bootstrap.Genesis(f.ctx, f.catalog, nodes)
	if err != nil || second.ID != first.ID {
		t.Fatal("repeat changed genesis or refused normal post-genesis data", second, err)
	}
	if status, err := f.repo.Profile(f.ctx, user); err != nil || status.ID != user {
		t.Fatal("repeat lost user", err)
	}
	if _, err := f.admins[0].Exec(f.ctx, `UPDATE runtime.identity_bootstrap SET catalog_digest=decode(repeat('00',32),'hex')`); err == nil {
		t.Fatal("bootstrap binding mutable")
	}
}

func TestIdentityGenesisRejectsExistingData(t *testing.T) {
	f, nodes := unsealedIdentity(t, "mp_identity_genesis_reject")
	owner := accountAdminOwnerID(t, f, 1)
	if _, err := f.admins[1].Exec(f.ctx, `INSERT INTO app.users(id,email_normalized,handle,display_name,state)
        VALUES($1,'existing@example.test','existing','Existing account','ACTIVE')`, owner); err != nil {
		t.Fatal(err)
	}
	result, err := bootstrap.Genesis(f.ctx, f.catalog, nodes)
	if err == nil || !strings.Contains(err.Error(), "refuses existing data") || result.ID != "" {
		t.Fatal("nonempty database reclassified as genesis", result, err)
	}
	for _, db := range f.admins {
		var n int
		if err := db.QueryRow(f.ctx, `SELECT count(*) FROM runtime.identity_bootstrap`).Scan(&n); err != nil || n != 0 {
			t.Fatal("failed preparation partially committed", n, err)
		}
	}
	if _, err := f.repo.Profile(f.ctx, owner); fault.Code(err) != "dependency_unavailable" {
		t.Fatal("unverified old data served", err)
	}
}

func TestIdentityGenesisResumesPartialReadiness(t *testing.T) {
	f, nodes := unsealedIdentity(t, "mp_identity_genesis_resume")
	if _, err := f.admins[1].Exec(f.ctx, `CREATE FUNCTION runtime.fixture_interrupt_genesis() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'fixture readiness commit failure' USING ERRCODE='40001';END;$$;
        CREATE TRIGGER fixture_interrupt_genesis BEFORE UPDATE ON runtime.identity_bootstrap FOR EACH ROW EXECUTE FUNCTION runtime.fixture_interrupt_genesis()`); err != nil {
		t.Fatal(err)
	}
	result, err := bootstrap.Genesis(f.ctx, f.catalog, nodes)
	if err == nil || result.ID != "" {
		t.Fatal("partial readiness reported success", result, err)
	}
	states := []string{"READY", "PREPARED"}
	var originalID string
	for i, db := range f.admins {
		var state, id string
		if err := db.QueryRow(f.ctx, `SELECT bootstrap_id::text,state FROM runtime.identity_bootstrap`).Scan(&id, &state); err != nil {
			t.Fatal(err)
		}
		if state != states[i] || (originalID != "" && id != originalID) {
			t.Fatal("partial proof inconsistent", state, id)
		}
		originalID = id
	}
	owner, _ := accountAdminOwner(t, f, 0, false)
	if _, err := f.admins[1].Exec(f.ctx, `DROP TRIGGER fixture_interrupt_genesis ON runtime.identity_bootstrap;DROP FUNCTION runtime.fixture_interrupt_genesis()`); err != nil {
		t.Fatal(err)
	}
	completed, err := bootstrap.Genesis(f.ctx, f.catalog, nodes)
	if err != nil || completed.ID != originalID {
		t.Fatal("partial genesis did not resume", completed, err)
	}
	if _, err := f.repo.Profile(f.ctx, owner); err != nil {
		t.Fatal("resume lost ready-owner data", err)
	}
	// Missing proof after READY is a recovery incident, never a new empty node.
	if _, err := f.admins[1].Exec(f.ctx, `ALTER TABLE runtime.identity_bootstrap DISABLE TRIGGER identity_bootstrap_monotonic;DELETE FROM runtime.identity_bootstrap;ALTER TABLE runtime.identity_bootstrap ENABLE TRIGGER identity_bootstrap_monotonic`); err != nil {
		t.Fatal(err)
	}
	if _, err := bootstrap.Genesis(f.ctx, f.catalog, nodes); err == nil || !strings.Contains(err.Error(), "missing primary proof") {
		t.Fatal("lost ready proof silently recreated", err)
	}
}
