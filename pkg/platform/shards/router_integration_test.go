//go:build integration

package shards_test

import (
	"context"
	"crypto/tls"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

const ownerA = "00000000-0000-0000-0000-000000000001" // Bucket 1987.
const ownerB = "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93" // Bucket 3448.

func fixtureCatalog(t *testing.T, fixture testkit.SQLShardFixture) (*shards.Catalog, shards.Spec) {
	t.Helper()
	spec := shards.Spec{Format: 1, MapVersion: 1, Service: "discovery", RecoveryEpoch: fixture.Epoch,
		Shards:     []shards.Endpoint{{ID: "shard-a", DSNFile: "a.dsn"}, {ID: "shard-b", DSNFile: "b.dsn"}},
		Placements: []shards.Placement{{First: 0, Last: 2047, ShardID: "shard-a", Generation: 1}, {First: 2048, Last: 4095, ShardID: "shard-b", Generation: 1}}}
	catalog, err := shards.NewCatalog(spec)
	if err != nil {
		t.Fatal(err)
	}
	return catalog, spec
}

func openRouter(t *testing.T, fixture testkit.SQLShardFixture, catalog *shards.Catalog, swapped bool) *shards.Router {
	t.Helper()
	directory := t.TempDir()
	for index, name := range []string{"a.dsn", "b.dsn"} {
		if swapped {
			index = 1 - index
		}
		if err := os.WriteFile(filepath.Join(directory, name), []byte(fixture.Nodes[index].RuntimeDSN), 0600); err != nil {
			t.Fatal(err)
		}
	}
	options := shards.DefaultOptions()
	options.MaxConnsPerShard, options.MaxInFlight, options.MaxPending = 2, 2, 2
	router, err := shards.Open(context.Background(), catalog, directory, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(router.Close)
	return router
}

func connect(t *testing.T, dsn string) *pgx.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	connection, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal("fixture SQL connection failed")
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = connection.Close(ctx)
	})
	return connection
}

func mustExec(t *testing.T, connection *pgx.Conn, statement string, args ...any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := connection.Exec(ctx, statement, args...); err != nil {
		t.Fatal(err)
	}
}

func routedValue(ctx context.Context, router *shards.Router, owner string) (string, error) {
	var value string
	err := router.WithOwner(ctx, owner, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		return tx.QueryRow(ctx, `SELECT value FROM app.payload WHERE owner_id=$1`, owner).Scan(&value)
	})
	return value, err
}

func prepareCore(t *testing.T, fixture testkit.SQLShardFixture, catalog *shards.Catalog) []*pgx.Conn {
	t.Helper()
	admins := []*pgx.Conn{}
	for _, node := range fixture.Nodes {
		migration := connect(t, node.MigrationDSN)
		mustExec(t, migration, `SET ROLE mp_discovery_owner`)
		mustExec(t, migration, `CREATE TABLE app.runtime_control(singleton boolean PRIMARY KEY, recovery_epoch uuid,restore_required boolean NOT NULL);
          INSERT INTO app.runtime_control VALUES(true,NULL,false);
          CREATE TABLE runtime.recovery_barrier(singleton boolean PRIMARY KEY,phase text NOT NULL,restore_id uuid);
          INSERT INTO runtime.recovery_barrier VALUES(true,'OPEN',NULL);
          CREATE TABLE app.payload(owner_id uuid PRIMARY KEY,value text NOT NULL);`+shards.Schema+`
          GRANT SELECT,INSERT,UPDATE,DELETE ON app.payload TO mp_discovery_runtime;
          GRANT EXECUTE ON FUNCTION runtime.owner_bucket(uuid),runtime.require_bucket(integer,text,text,bigint,uuid) TO mp_discovery_runtime;`)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := shards.Initialize(ctx, node.MigrationDSN, catalog, node.ID)
		cancel()
		if err != nil {
			t.Fatal("initialize real SQL placement", err)
		}
		admins = append(admins, connect(t, node.AdminDSN))
	}
	mustExec(t, admins[0], `INSERT INTO app.payload VALUES($1,'original-a')`, ownerA)
	mustExec(t, admins[1], `INSERT INTO app.payload VALUES($1,'healthy-b')`, ownerB)
	return admins
}

func errorTransactions(t *testing.T, router *shards.Router) float64 {
	t.Helper()
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(router)
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var count float64
	for _, family := range families {
		if family.GetName() != "memoryplanet_shard_transactions_total" {
			continue
		}
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if label.GetName() == "outcome" && label.GetValue() == "error" {
					count += metric.GetCounter().GetValue()
				}
			}
		}
	}
	return count
}

func TestSQLShardRouting(t *testing.T) {
	fixture := testkit.SQLShards(t, "routing_core")
	catalog, spec := fixtureCatalog(t, fixture)
	admins := prepareCore(t, fixture, catalog)
	t.Run("bootstrap prepares placement planner statistics", func(t *testing.T) {
		for i, admin := range admins {
			var routes, identities int
			err := admin.QueryRow(t.Context(), `SELECT
                (SELECT reltuples::integer FROM pg_class WHERE oid='runtime.bucket_routes'::regclass),
                (SELECT reltuples::integer FROM pg_class WHERE oid='runtime.shard_identity'::regclass)`).Scan(&routes, &identities)
			if err != nil || routes != 2048 || identities != 1 {
				t.Fatalf("primary %d starts without placement statistics: routes=%d identities=%d error=%v", i, routes, identities, err)
			}
		}
	})
	router := openRouter(t, fixture, catalog, false)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	t.Run("actual TLS and dedicated role", func(t *testing.T) {
		err := router.WithOwner(ctx, ownerA, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
			var login, version string
			if err := tx.QueryRow(ctx, `SELECT current_user,(SELECT version FROM pg_stat_ssl WHERE pid=pg_backend_pid())`).Scan(&login, &version); err != nil {
				return err
			}
			if login != "mp_discovery_runtime" || version != "TLSv1.3" {
				return errors.New("wrong runtime role or TLS protocol")
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
	t.Run("SQL and Go hash agree", func(t *testing.T) {
		connection := connect(t, fixture.Nodes[0].RuntimeDSN)
		ids := []string{ownerA, ownerB}
		for range 1000 {
			ids = append(ids, uuid.NewString())
		}
		rows, err := connection.Query(ctx, `SELECT owner,runtime.owner_bucket(owner::uuid) FROM unnest($1::text[]) AS owner`, ids)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		count := 0
		for rows.Next() {
			var owner string
			var actual int
			if err := rows.Scan(&owner, &actual); err != nil {
				t.Fatal(err)
			}
			expected, err := shards.OwnerBucket(owner)
			if err != nil || expected != actual {
				t.Fatal("SQL and Go owner bucket differ", owner, expected, actual, err)
			}
			count++
		}
		if rows.Err() != nil || count != len(ids) {
			t.Fatal("hash rows incomplete", rows.Err())
		}
	})
	t.Run("idempotent bootstrap", func(t *testing.T) {
		for _, node := range fixture.Nodes {
			if err := shards.Initialize(ctx, node.MigrationDSN, catalog, node.ID); err != nil {
				t.Fatal(err)
			}
		}
		if err := shards.Initialize(ctx, fixture.Nodes[0].RuntimeDSN, catalog, "shard-a"); err == nil {
			t.Fatal("runtime could initialize placement")
		}
	})
	t.Run("owner partition and no miss fallback", func(t *testing.T) {
		for owner, expected := range map[string]string{ownerA: "original-a", ownerB: "healthy-b"} {
			value, err := routedValue(ctx, router, owner)
			if err != nil || value != expected {
				t.Fatal("wrong primary selected", value, err)
			}
		}
		mustExec(t, admins[1], `INSERT INTO app.payload VALUES($1,'wrong-shard-decoy')`, ownerA)
		value, err := routedValue(ctx, router, ownerA)
		if err != nil || value != "original-a" {
			t.Fatal("owner UUID did not determine the primary", value, err)
		}
	})
	t.Run("runtime cannot change routing metadata", func(t *testing.T) {
		connection := connect(t, fixture.Nodes[0].RuntimeDSN)
		for _, sql := range []string{`SELECT * FROM runtime.bucket_routes`, `UPDATE runtime.bucket_routes SET generation=2`, `UPDATE runtime.shard_identity SET service='identity'`, `SET ROLE mp_discovery_owner`} {
			if _, err := connection.Exec(ctx, sql); err == nil {
				t.Fatal("runtime routing privilege escaped")
			}
		}
	})
	t.Run("callback failure rolls back without replay", func(t *testing.T) {
		calls := 0
		sentinel := errors.New("application rejected the command")
		err := router.WithOwner(ctx, ownerA, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
			calls++
			if _, err := tx.Exec(ctx, `UPDATE app.payload SET value='must-rollback' WHERE owner_id=$1`, ownerA); err != nil {
				return err
			}
			return sentinel
		})
		value, readErr := routedValue(ctx, router, ownerA)
		if !errors.Is(err, sentinel) || readErr != nil || calls != 1 || value != "original-a" {
			t.Fatal("transaction rollback or replay contract failed", err, readErr, calls, value)
		}
	})
	t.Run("wrong endpoint is fenced", func(t *testing.T) {
		swapped := openRouter(t, fixture, catalog, true)
		if _, err := routedValue(ctx, swapped, ownerA); !errors.Is(err, shards.ErrRouteUnavailable) {
			t.Fatal("wrong physical primary accepted", err)
		}
	})
	t.Run("fence waits for transaction then rejects stale map", func(t *testing.T) {
		entered, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
		defer close(release)
		go func() {
			done <- router.WithOwner(ctx, ownerA, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
				_, err := tx.Exec(ctx, `UPDATE app.payload SET value='committed-before-fence' WHERE owner_id=$1`, ownerA)
				return err
			})
		}()
		select {
		case <-entered:
		case err := <-done:
			t.Fatal("transaction failed before fence test", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		mustExec(t, admins[0], `SET lock_timeout='100ms'`)
		_, err := admins[0].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=1987`)
		var pg *pgconn.PgError
		if !errors.As(err, &pg) || pg.Code != "55P03" {
			t.Fatal("fence did not wait for in-flight transaction", err)
		}
		mustExec(t, admins[0], `SET lock_timeout=0`)
		release <- struct{}{}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		mustExec(t, admins[0], `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=1987`)
		called := false
		err = router.WithOwner(ctx, ownerA, func(context.Context, pgx.Tx, shards.Route) error { called = true; return nil })
		if !errors.Is(err, shards.ErrRouteUnavailable) || called {
			t.Fatal("stale route reached application SQL", err, called)
		}
		if err := shards.Initialize(ctx, fixture.Nodes[0].MigrationDSN, catalog, "shard-a"); err == nil {
			t.Fatal("bootstrap silently reopened a fenced bucket")
		}
	})
	t.Run("moved bucket reads and writes only the new generation", func(t *testing.T) {
		mustExec(t, admins[1], `UPDATE app.payload SET value='copied-to-b' WHERE owner_id=$1`, ownerA)
		mustExec(t, admins[1], `INSERT INTO runtime.bucket_routes VALUES(1987,'shard-b',2,$1,'ACTIVE')`, fixture.Epoch)
		spec.MapVersion = 2
		spec.Placements = []shards.Placement{{First: 0, Last: 1986, ShardID: "shard-a", Generation: 1}, {First: 1987, Last: 1987, ShardID: "shard-b", Generation: 2}, {First: 1988, Last: 2047, ShardID: "shard-a", Generation: 1}, {First: 2048, Last: 4095, ShardID: "shard-b", Generation: 1}}
		moved, err := shards.NewCatalog(spec)
		if err != nil {
			t.Fatal(err)
		}
		next := openRouter(t, fixture, moved, false)
		if value, err := routedValue(ctx, next, ownerA); err != nil || value != "copied-to-b" {
			t.Fatal(value, err)
		}
		if err := next.WithOwner(ctx, ownerA, func(ctx context.Context, tx pgx.Tx, route shards.Route) error {
			if route.ShardID != "shard-b" || route.Generation != 2 {
				return errors.New("wrong moved route")
			}
			_, err := tx.Exec(ctx, `UPDATE app.payload SET value='new-b-write' WHERE owner_id=$1`, ownerA)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		var old string
		if err := admins[0].QueryRow(ctx, `SELECT value FROM app.payload WHERE owner_id=$1`, ownerA).Scan(&old); err != nil || old != "committed-before-fence" {
			t.Fatal("new write reached old primary", old, err)
		}
		if err := shards.Initialize(ctx, fixture.Nodes[1].MigrationDSN, moved, "shard-b"); err == nil {
			t.Fatal("bootstrap accepted a move catalogue")
		}
		for _, mutation := range []string{"generation", "epoch"} {
			wrong := spec
			wrong.Placements = append([]shards.Placement(nil), spec.Placements...)
			if mutation == "generation" {
				wrong.Placements[1].Generation = 3
			} else {
				wrong.RecoveryEpoch = uuid.NewString()
			}
			bad, err := shards.NewCatalog(wrong)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := routedValue(ctx, openRouter(t, fixture, bad, false), ownerA); !errors.Is(err, shards.ErrRouteUnavailable) {
				t.Fatal("stale generation or recovery epoch accepted", mutation, err)
			}
		}
	})
	t.Run("restore freeze blocks reads", func(t *testing.T) {
		mustExec(t, admins[1], `UPDATE runtime.recovery_barrier SET phase='FROZEN'`)
		if _, err := routedValue(ctx, router, ownerB); !errors.Is(err, shards.ErrRouteUnavailable) {
			t.Fatal("frozen shard served reads", err)
		}
		mustExec(t, admins[1], `UPDATE runtime.recovery_barrier SET phase='OPEN'`)
		if value, err := routedValue(ctx, router, ownerB); err != nil || value != "healthy-b" {
			t.Fatal(value, err)
		}
	})
	t.Run("runtime privileges checked on real connection", func(t *testing.T) {
		mustExec(t, admins[1], `ALTER ROLE mp_discovery_runtime SUPERUSER`)
		defer mustExec(t, admins[1], `ALTER ROLE mp_discovery_runtime NOSUPERUSER`)
		privileged := openRouter(t, fixture, catalog, false)
		called := false
		err := privileged.WithOwner(ctx, ownerB, func(context.Context, pgx.Tx, shards.Route) error { called = true; return nil })
		if err == nil || called {
			t.Fatal("privileged runtime login reached application SQL", err, called)
		}
	})
	t.Run("foreign certificate authority is rejected", func(t *testing.T) {
		foreign := testkit.CA(t).Issue(t, "discovery")
		directory := t.TempDir()
		for index, name := range []string{"a.dsn", "b.dsn"} {
			endpoint, err := url.Parse(fixture.Nodes[index].RuntimeDSN)
			if err != nil {
				t.Fatal("fixture URL invalid")
			}
			query := endpoint.Query()
			query.Set("sslrootcert", foreign.CA)
			endpoint.RawQuery = query.Encode()
			if err := os.WriteFile(filepath.Join(directory, name), []byte(endpoint.String()), 0600); err != nil {
				t.Fatal(err)
			}
		}
		untrusted, err := shards.Open(ctx, catalog, directory, shards.DefaultOptions())
		if err != nil {
			t.Fatal(err)
		}
		defer untrusted.Close()
		_, err = routedValue(ctx, untrusted, ownerB)
		var verification *tls.CertificateVerificationError
		if !errors.As(err, &verification) {
			t.Fatal("foreign CA did not fail certificate verification", err)
		}
	})
	t.Run("panic rolls back and is recorded as an error", func(t *testing.T) {
		before := errorTransactions(t, router)
		func() {
			defer func() {
				if recover() == nil {
					t.Error("application panic was swallowed")
				}
			}()
			_ = router.WithOwner(ctx, ownerB, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
				if _, err := tx.Exec(ctx, `UPDATE app.payload SET value='panic-write' WHERE owner_id=$1`, ownerB); err != nil {
					t.Fatal(err)
				}
				panic("fixture application panic")
			})
		}()
		value, err := routedValue(ctx, router, ownerB)
		if err != nil || value != "healthy-b" {
			t.Fatal("panicking transaction committed or leaked its connection", value, err)
		}
		if after := errorTransactions(t, router); after != before+1 {
			t.Fatal("panic did not produce exactly one failed transaction", before, after)
		}
	})
	t.Run("metrics report bounded shard labels and transaction outcomes", func(t *testing.T) {
		registry := prometheus.NewPedanticRegistry()
		registry.MustRegister(router)
		families, err := registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		outcomes := map[string]bool{}
		for _, family := range families {
			if family.GetName() != "memoryplanet_shard_transactions_total" {
				continue
			}
			for _, metric := range family.Metric {
				for _, label := range metric.Label {
					switch label.GetName() {
					case "shard":
						if label.GetValue() != "shard-a" && label.GetValue() != "shard-b" {
							t.Fatal("unbounded shard label")
						}
					case "outcome":
						outcomes[label.GetValue()] = true
					default:
						t.Fatal("unexpected transaction metric label", label.GetName())
					}
				}
			}
		}
		for _, outcome := range []string{"success", "error", "route_unavailable"} {
			if !outcomes[outcome] {
				t.Fatal("real transaction outcome was not recorded", outcome)
			}
		}
	})
	t.Run("constructor rejects unsafe connection configuration", func(t *testing.T) {
		for _, mode := range []string{"disable", "allow", "prefer", "require", "verify-ca"} {
			directory := t.TempDir()
			endpoint, err := url.Parse(fixture.Nodes[0].RuntimeDSN)
			if err != nil {
				t.Fatal("fixture URL invalid")
			}
			query := endpoint.Query()
			query.Set("sslmode", mode)
			endpoint.RawQuery = query.Encode()
			for _, name := range []string{"a.dsn", "b.dsn"} {
				if err := os.WriteFile(filepath.Join(directory, name), []byte(endpoint.String()), 0600); err != nil {
					t.Fatal(err)
				}
			}
			bad, err := shards.Open(ctx, catalog, directory, shards.DefaultOptions())
			if bad != nil {
				bad.Close()
			}
			if err == nil {
				t.Fatal("unverified TLS allowed", mode)
			}
		}
	})
}

func TestRouterIsolatesPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "routing_core")
	catalog, _ := fixtureCatalog(t, fixture)
	started := time.Now()
	router := openRouter(t, fixture, catalog, false)
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(router)
	if _, err := registry.Gather(); err != nil {
		t.Fatal(err)
	}
	if time.Since(started) > time.Second {
		t.Fatal("router eagerly waited for unavailable shard")
	}
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_, err := routedValue(ctx, router, ownerA)
		done <- err
	}()
	for range 4 {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		value, err := routedValue(ctx, router, ownerB)
		cancel()
		if err != nil || value != "healthy-b" {
			t.Fatal("one failed primary blocked another shard", value, err)
		}
	}
	if err := <-done; err == nil {
		t.Fatal("paused primary unexpectedly answered")
	}
	if value, err := routedValue(context.Background(), router, ownerB); err != nil || value != "healthy-b" {
		t.Fatal("cancelled request leaked admission", value, err)
	}
}
