//go:build integration

package shards_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func TestSQLControlPlacement(t *testing.T) {
	fixture := testkit.SQLShards(t, "routing_control")
	_, spec := fixtureCatalog(t, fixture)
	spec.ControlShard = "shard-a"
	catalog, err := shards.NewCatalog(spec)
	if err != nil {
		t.Fatal(err)
	}
	dsns := map[string]string{}
	admins := []*pgx.Conn{}
	for _, node := range fixture.Nodes {
		migration := connect(t, node.MigrationDSN)
		mustExec(t, migration, `SET ROLE mp_discovery_owner`)
		mustExec(t, migration, `CREATE TABLE app.runtime_control(singleton boolean PRIMARY KEY,recovery_epoch uuid,restore_required boolean NOT NULL);
            INSERT INTO app.runtime_control VALUES(true,NULL,false);
            CREATE TABLE runtime.recovery_barrier(singleton boolean PRIMARY KEY,phase text NOT NULL,restore_id uuid);
            INSERT INTO runtime.recovery_barrier VALUES(true,'OPEN',NULL);
            CREATE TABLE app.payload(owner_id uuid PRIMARY KEY,value text NOT NULL);`+
			shards.Schema+shards.GlobalSchema+shards.ControlSchema+`
            GRANT SELECT,INSERT,UPDATE,DELETE ON app.payload TO mp_discovery_runtime;
            GRANT EXECUTE ON FUNCTION runtime.owner_bucket(uuid),runtime.require_bucket(integer,text,text,bigint,uuid),
              runtime.require_shard(text,text,uuid),runtime.require_control(text,text,uuid,bigint,bytea) TO mp_discovery_runtime;`)
		if err := shards.Initialize(t.Context(), node.MigrationDSN, catalog, node.ID); err != nil {
			t.Fatal(err)
		}
		dsns[node.ID] = node.MigrationDSN
		admins = append(admins, connect(t, node.AdminDSN))
	}
	router := openRouter(t, fixture, catalog, false)
	entered := false
	if err := router.WithControl(t.Context(), func(context.Context, pgx.Tx) error { entered = true; return nil }); !errors.Is(err, shards.ErrRouteUnavailable) || entered {
		t.Fatal("declared but unready control admitted work", entered, err)
	}
	calls := 0
	initialize := func(ctx context.Context, tx pgx.Tx) error {
		calls++
		_, err := tx.Exec(ctx, `INSERT INTO app.payload VALUES($1,'global-ledger')`, ownerA)
		return err
	}
	t.Run("all_primaries_must_declare_the_same_placement", func(t *testing.T) {
		mustExec(t, admins[1], `UPDATE runtime.control_placement SET control_shard='shard-b' WHERE singleton`)
		if err := shards.InitializeControl(t.Context(), catalog, dsns, initialize); err == nil || calls != 0 {
			t.Fatal("split declarations activated control", calls, err)
		}
		mustExec(t, admins[1], `UPDATE runtime.control_placement SET control_shard='shard-a' WHERE singleton`)
		missing := map[string]string{"shard-a": dsns["shard-a"]}
		if err := shards.InitializeControl(t.Context(), catalog, missing, initialize); err == nil || calls != 0 {
			t.Fatal("partial bootstrap activated control", err)
		}
	})
	t.Run("initializer_and_ready_commit_together_and_retry_does_not_reset_data", func(t *testing.T) {
		refusal := errors.New("fixture genesis rejected")
		if err := shards.InitializeControl(t.Context(), catalog, dsns, func(ctx context.Context, tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `INSERT INTO app.payload VALUES($1,'rolled-back')`, ownerA); err != nil {
				return err
			}
			return refusal
		}); !errors.Is(err, refusal) {
			t.Fatal(err)
		}
		var rows int
		if err := admins[0].QueryRow(t.Context(), `SELECT count(*) FROM app.payload`).Scan(&rows); err != nil || rows != 0 {
			t.Fatal("partial genesis escaped", rows, err)
		}
		if err := router.WithControl(t.Context(), func(context.Context, pgx.Tx) error { return nil }); !errors.Is(err, shards.ErrRouteUnavailable) {
			t.Fatal("failed genesis published READY", err)
		}
		for range 2 {
			if err := shards.InitializeControl(t.Context(), catalog, dsns, initialize); err != nil {
				t.Fatal(err)
			}
		}
		if calls != 1 {
			t.Fatal("activation repeated service genesis", calls)
		}
		var value string
		err := router.WithControl(t.Context(), func(ctx context.Context, tx pgx.Tx) error {
			return tx.QueryRow(ctx, `SELECT value FROM app.payload WHERE owner_id=$1`, ownerA).Scan(&value)
		})
		if err != nil || value != "global-ledger" {
			t.Fatal(value, err)
		}
	})
	t.Run("config_substitution_and_runtime_metadata_writes_cannot_move_authority", func(t *testing.T) {
		altered := spec
		altered.ControlShard = "shard-b"
		foreign, err := shards.NewCatalog(altered)
		if err != nil {
			t.Fatal(err)
		}
		wrong := openRouter(t, fixture, foreign, false)
		if err := wrong.WithControl(t.Context(), func(context.Context, pgx.Tx) error { return nil }); !errors.Is(err, shards.ErrRouteUnavailable) {
			t.Fatal("new control config reset ledger", err)
		}
		if err := shards.Initialize(t.Context(), fixture.Nodes[1].MigrationDSN, foreign, "shard-b"); err == nil {
			t.Fatal("bootstrap moved installed control")
		}
		runtime := connect(t, fixture.Nodes[0].RuntimeDSN)
		if _, err := runtime.Exec(t.Context(), `UPDATE runtime.control_placement SET ready=true`); err == nil {
			t.Fatal("runtime could activate metadata")
		}
		moved := spec
		moved.MapVersion++
		newCatalogue, err := shards.NewCatalog(moved)
		if err != nil {
			t.Fatal(err)
		}
		if err := openRouter(t, fixture, newCatalogue, false).WithControl(t.Context(), func(context.Context, pgx.Tx) error { return nil }); !errors.Is(err, shards.ErrRouteUnavailable) {
			t.Fatal("new catalogue bypassed old commitment", err)
		}
	})
	t.Run("physical_identity_epoch_and_recovery_barrier_are_required", func(t *testing.T) {
		stale := spec
		stale.RecoveryEpoch = "00000000-0000-0000-0000-000000000001"
		staleCatalogue, err := shards.NewCatalog(stale)
		if err != nil {
			t.Fatal(err)
		}
		if err := openRouter(t, fixture, staleCatalogue, false).WithControl(t.Context(), func(context.Context, pgx.Tx) error { return nil }); !errors.Is(err, shards.ErrRouteUnavailable) {
			t.Fatal("wrong recovery epoch accepted control", err)
		}
		swapped := openRouter(t, fixture, catalog, true)
		if err := swapped.WithControl(t.Context(), func(context.Context, pgx.Tx) error { return nil }); !errors.Is(err, shards.ErrRouteUnavailable) {
			t.Fatal("wrong physical primary accepted control", err)
		}
		mustExec(t, admins[0], `UPDATE app.runtime_control SET restore_required=true WHERE singleton`)
		if err := router.WithControl(t.Context(), func(context.Context, pgx.Tx) error { return nil }); !errors.Is(err, shards.ErrRouteUnavailable) {
			t.Fatal("frozen control served", err)
		}
		mustExec(t, admins[0], `UPDATE app.runtime_control SET restore_required=false WHERE singleton`)
	})
	mustExec(t, admins[1], `INSERT INTO app.payload VALUES($1,'independent-owner-b')`, ownerB)
	t.Log("Control activation verified all primary declarations; genesis committed once, runtime could not move placement, and stale catalogue/epoch/physical identity refused")
}

func TestControlWithUnavailablePrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "routing_control")
	_, spec := fixtureCatalog(t, fixture)
	spec.ControlShard = "shard-a"
	catalog, err := shards.NewCatalog(spec)
	if err != nil {
		t.Fatal(err)
	}
	router := openRouter(t, fixture, catalog, false)
	ctx, cancel := context.WithTimeout(t.Context(), 700*time.Millisecond)
	defer cancel()
	entered := false
	if err := router.WithControl(ctx, func(context.Context, pgx.Tx) error { entered = true; return nil }); err == nil || entered {
		t.Fatal("failed control fell back to B", entered, err)
	}
	ownerCtx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	value, err := routedValue(ownerCtx, router, ownerB)
	if err != nil || value != "independent-owner-b" {
		t.Fatal("unavailable control stopped independent owner read", value, err)
	}
}
