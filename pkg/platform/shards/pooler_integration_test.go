//go:build integration

package shards_test

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func poolerCredentials(t *testing.T) (testkit.SQLShardFixture, string) {
	t.Helper()
	path := os.Getenv("MP_TEST_SQL_POOLERS")
	if path == "" {
		t.Skip("run tools/integration/pooler.py for the real PgBouncer fixture")
	}
	raw, err := os.ReadFile(path)
	var input struct {
		Format int `json:"format"`
		Nodes  []struct {
			ID      string `json:"id"`
			DSNFile string `json:"dsn_file"`
		} `json:"nodes"`
	}
	if err != nil || len(raw) > 65536 || json.Unmarshal(raw, &input) != nil || input.Format != 1 || len(input.Nodes) != 2 {
		t.Fatal("pooler fixture unavailable")
	}
	fixture := testkit.SQLShards(t, "routing_core")
	directory := filepath.Dir(path)
	read := func(name string) string {
		raw, err := os.ReadFile(filepath.Join(directory, name))
		if err != nil || len(raw) > 32768 {
			t.Fatal("pooler fixture credential unavailable")
		}
		u, err := url.Parse(string(raw))
		if err != nil || u.Scheme != "postgresql" || u.Hostname() != "127.0.0.1" || u.Query().Get("sslmode") != "verify-full" {
			t.Fatal("pooler fixture must be a verified loopback endpoint")
		}
		return u.String()
	}
	for index, node := range input.Nodes {
		if node.ID != fixture.Nodes[index].ID || node.DSNFile != []string{"node-0.pooler.dsn", "node-1.pooler.dsn"}[index] {
			t.Fatal("pooler fixture identity differs")
		}
		fixture.Nodes[index].RuntimeDSN = read(node.DSNFile)
	}
	return fixture, read("trust.pooler.dsn")
}

func TestTransactionPoolRuntime(t *testing.T) {
	pooled, trust := poolerCredentials(t)
	direct := testkit.SQLShards(t, "routing_core")
	catalog, spec := fixtureCatalog(t, direct)
	admins := prepareCore(t, direct, catalog)
	for _, node := range direct.Nodes {
		migration := connect(t, node.MigrationDSN)
		mustExec(t, migration, `SET ROLE mp_discovery_owner`)
		mustExec(t, migration, shards.GlobalSchema+shards.BatchSchema+shards.PreparedSchema+`
          GRANT EXECUTE ON FUNCTION runtime.require_buckets(integer[],text,text,bigint[],uuid),
          runtime.require_prepared_identity(text,text,uuid) TO mp_discovery_runtime;
          GRANT SELECT,INSERT,UPDATE,DELETE ON runtime.prepared_gates,runtime.prepared_receipts TO mp_discovery_runtime;`)
	}
	t.Run("SCRAM-PLUS probe refuses a pooler without channel binding", func(t *testing.T) {
		// Use only the shared authentication policy here. A direct Router also
		// sends PostgreSQL-only startup GUCs, which PgBouncer rejects before it
		// reaches SASL and therefore cannot prove this authentication boundary.
		config, err := pgx.ParseConfig(pooled.Nodes[0].RuntimeDSN)
		if err != nil {
			t.Fatal("invalid isolated pooler DSN")
		}
		config.ChannelBinding = "require"
		config.RequireAuth = "scram-sha-256"
		config.TLSConfig.MinVersion = tls.VersionTLS13
		connection, err := pgx.ConnectConfig(t.Context(), config)
		if connection != nil {
			_ = connection.Close(t.Context())
		}
		if err == nil || !strings.Contains(err.Error(), "channel binding") {
			t.Fatal("pooler accepted mandatory SCRAM-PLUS")
		}
	})
	for index := range spec.Shards {
		spec.Shards[index].ConnectionMode = shards.TransactionPool
	}
	catalog, err := shards.NewCatalog(spec)
	if err != nil {
		t.Fatal(err)
	}
	router := openRouter(t, pooled, catalog, false)
	t.Run("verified TLS on both hops and transaction-local settings", func(t *testing.T) {
		ctx := correlation.With(t.Context(), uuid.NewString())
		err := router.WithOwner(ctx, ownerA, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
			wire, ok := tx.Conn().PgConn().Conn().(*tls.Conn)
			if !ok || wire.ConnectionState().Version != tls.VersionTLS13 {
				t.Fatal("frontend connection is not TLS1.3")
			}
			var version, epoch, request, statement, idle string
			err := tx.QueryRow(ctx, `SELECT version,current_setting('app.recovery_epoch'),current_setting('app.correlation_id'),
              current_setting('statement_timeout'),current_setting('idle_in_transaction_session_timeout')
              FROM pg_stat_ssl WHERE pid=pg_backend_pid()`).Scan(&version, &epoch, &request, &statement, &idle)
			if err != nil {
				return err
			}
			if version != "TLSv1.3" || epoch != pooled.Epoch || request != correlation.From(ctx) || statement != "5s" || idle != "10s" {
				t.Fatal("backend TLS or transaction settings differ")
			}
			return nil
		})
		if err != nil {
			t.Fatal("routed pooler transaction failed", err)
		}
		for _, owner := range []string{ownerA, ownerB} {
			if _, err := routedValue(t.Context(), router, owner); err != nil {
				t.Fatal("second primary unavailable through pooler", err)
			}
		}
		mustExec(t, admins[0], `SELECT 1`)
	})
	t.Run("typed JSON binary arrays and timestamps retain their meaning", func(t *testing.T) {
		binary := []byte{0, 1, 255}
		at := time.Date(2026, 12, 1, 12, 30, 0, 0, time.UTC)
		err := router.WithOwner(t.Context(), ownerA, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
			var document, bytes []byte
			var owners []string
			var observed time.Time
			if err := tx.QueryRow(ctx, `SELECT $1::jsonb,$2::bytea,$3::uuid[],$4::timestamptz`,
				[]byte(`{"text":"memory","count":2}`), binary, []string{ownerA, ownerB}, at).
				Scan(&document, &bytes, &owners, &observed); err != nil {
				return err
			}
			var decoded struct {
				Text  string `json:"text"`
				Count int    `json:"count"`
			}
			if json.Unmarshal(document, &decoded) != nil || decoded.Text != "memory" || decoded.Count != 2 || !slices.Equal(binary, bytes) || !slices.Equal(owners, []string{ownerA, ownerB}) || !observed.Equal(at) {
				t.Fatal("pooler query mode changed parameter or result types")
			}
			return nil
		})
		if err != nil {
			t.Fatal("typed pooler query failed", err)
		}
	})
	t.Run("independent frontends reuse one backend without leaking context", func(t *testing.T) {
		other := openRouter(t, pooled, catalog, false)
		var backend int32
		for index, client := range []*shards.Router{router, other, router} {
			ctx := correlation.With(t.Context(), uuid.NewString())
			err := client.WithOwner(ctx, ownerA, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
				var pid int32
				var request string
				if err := tx.QueryRow(ctx, `SELECT pg_backend_pid(),current_setting('app.correlation_id')`).Scan(&pid, &request); err != nil {
					return err
				}
				if index == 0 {
					backend = pid
				} else if backend != pid {
					t.Fatal("single-server transaction pool did not reuse its backend")
				}
				if request != correlation.From(ctx) {
					t.Fatal("previous frontend's correlation leaked")
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		}
	})
	t.Run("rollback and cancellation preserve the next request", func(t *testing.T) {
		marker := errors.New("rollback the domain operation")
		err := router.WithOwner(t.Context(), ownerA, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
			if _, err := tx.Exec(ctx, `UPDATE app.payload SET value='must-rollback' WHERE owner_id=$1`, ownerA); err != nil {
				return err
			}
			return marker
		})
		if !errors.Is(err, marker) {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
		defer cancel()
		err = router.WithOwner(ctx, ownerA, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
			_, err := tx.Exec(ctx, `SELECT pg_sleep(5)`)
			return err
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("query did not observe cancellation")
		}
		value, err := routedValue(t.Context(), router, ownerA)
		if err != nil || value != "original-a" {
			t.Fatal("cancelled or rolled-back root affected its successor", err)
		}
	})
	t.Run("prepared commit and replay survive transaction pooling", func(t *testing.T) {
		part, err := router.Participant(uuid.NewString(), []string{ownerA}, sha256.Sum256([]byte("pooler command")))
		if err != nil {
			t.Fatal(err)
		}
		state, err := router.Prepare(t.Context(), part, func(ctx context.Context, tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `UPDATE app.payload SET value='pooler-committed' WHERE owner_id=$1`, ownerA)
			return err
		})
		if err != nil || state != shards.PreparedPending {
			t.Fatal("pooler prepare failed", state, err)
		}
		for range 2 {
			state, err = router.FinishPrepared(t.Context(), part, shards.CommitPrepared)
			if err != nil || state != shards.PreparedCommitted {
				t.Fatal("pooler commit/replay failed", state, err)
			}
		}
		value, err := routedValue(t.Context(), router, ownerA)
		if err != nil || value != "pooler-committed" {
			t.Fatal("prepared result unavailable", err)
		}
	})
	t.Run("fenced owner stays unavailable without touching its neighbour", func(t *testing.T) {
		mustExec(t, admins[0], `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=1987`)
		if _, err := routedValue(t.Context(), router, ownerA); !errors.Is(err, shards.ErrRouteUnavailable) {
			t.Fatal("pooler bypassed owner fencing", err)
		}
		if value, err := routedValue(t.Context(), router, ownerB); err != nil || value != "healthy-b" {
			t.Fatal("healthy primary affected by fencing", err)
		}
	})
	t.Run("trust authentication is refused even through verified TLS", func(t *testing.T) {
		untrusted := pooled
		untrusted.Nodes = append([]testkit.SQLShardNode(nil), pooled.Nodes...)
		untrusted.Nodes[0].RuntimeDSN = trust
		client := openRouter(t, untrusted, catalog, false)
		_, err := routedValue(t.Context(), client, ownerA)
		if err == nil || !strings.Contains(err.Error(), "authentication method") {
			t.Fatal("pooler trust login was not rejected by mandatory SCRAM")
		}
	})
}
