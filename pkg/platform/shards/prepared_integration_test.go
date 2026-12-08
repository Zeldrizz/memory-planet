//go:build integration

package shards_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func preparedRouter(t *testing.T, f testkit.SQLShardFixture, catalog *shards.Catalog) *shards.Router {
	t.Helper()
	dir := t.TempDir()
	for i, name := range []string{"a.dsn", "b.dsn"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(f.Nodes[i].RuntimeDSN), 0600); err != nil {
			t.Fatal(err)
		}
	}
	opts := shards.DefaultOptions()
	opts.MaxConnsPerShard, opts.MaxInFlight = 1, 1
	r, err := shards.Open(t.Context(), catalog, dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	return r
}

func TestSQLPreparedParticipants(t *testing.T) {
	root := t
	f := testkit.SQLShards(t, "routing_prepared")
	catalog, spec := fixtureCatalog(t, f)
	admins := prepareCore(t, f, catalog)
	for _, node := range f.Nodes {
		migration := connect(t, node.MigrationDSN)
		mustExec(t, migration, `SET ROLE mp_discovery_owner`)
		mustExec(t, migration, shards.GlobalSchema+shards.BatchSchema+shards.PreparedSchema+`
            GRANT EXECUTE ON FUNCTION runtime.require_buckets(integer[],text,text,bigint[],uuid),
              runtime.require_prepared_identity(text,text,uuid) TO mp_discovery_runtime;
            GRANT SELECT,INSERT,UPDATE,DELETE ON runtime.prepared_gates,runtime.prepared_receipts TO mp_discovery_runtime;`)
	}
	r := preparedRouter(t, f, catalog)
	ctx := t.Context()
	digest := sha256.Sum256([]byte("one relationship command"))
	newPart := func(t *testing.T, r *shards.Router, owner string) shards.Participant {
		t.Helper()
		p, err := r.Participant(uuid.NewString(), []string{owner}, digest)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	prepare := func(t *testing.T, r *shards.Router, p shards.Participant, owner, value string) {
		t.Helper()
		state, err := r.Prepare(ctx, p, func(ctx context.Context, tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `UPDATE app.payload SET value=$2 WHERE owner_id=$1`, owner, value)
			return err
		})
		if err != nil || state != shards.PreparedPending {
			t.Fatal("prepare", state, err)
		}
	}
	finish := func(t *testing.T, r *shards.Router, p shards.Participant, decision shards.PreparedDecision, want shards.PreparedState) {
		t.Helper()
		state, err := r.FinishPrepared(ctx, p, decision)
		if err != nil || state != want {
			t.Fatal("finish", state, err)
		}
	}
	value := func(t *testing.T, index int, owner, want string) {
		t.Helper()
		var got string
		if err := admins[index].QueryRow(ctx, `SELECT value FROM app.payload WHERE owner_id=$1`, owner).Scan(&got); err != nil || got != want {
			t.Fatal("domain value", got, err)
		}
	}
	t.Run("prepared effect invisible, connection released, restart and exact replay", func(t *testing.T) {
		commandID := uuid.NewString()
		p, _ := r.Participant(commandID, []string{ownerA}, digest)
		prepare(t, r, p, ownerA, "committed-once")
		value(t, 0, ownerA, "original-a")
		state, err := r.InspectPrepared(ctx, p)
		if err != nil || state != shards.PreparedPending {
			t.Fatal("inspect prepared", state, err)
		}
		r.Close()
		r = preparedRouter(root, f, catalog)
		p, err = r.Participant(commandID, []string{ownerA}, digest)
		if err != nil {
			t.Fatal(err)
		}
		finish(t, r, p, shards.CommitPrepared, shards.PreparedCommitted)
		finish(t, r, p, shards.CommitPrepared, shards.PreparedCommitted)
		calls := 0
		state, err = r.Prepare(ctx, p, func(context.Context, pgx.Tx) error { calls++; return nil })
		if err != nil || state != shards.PreparedCommitted || calls != 0 {
			t.Fatal("committed effect replayed", state, calls, err)
		}
		value(t, 0, ownerA, "committed-once")
		if _, err = r.FinishPrepared(ctx, p, shards.AbortPrepared); !errors.Is(err, shards.ErrPreparedConflict) {
			t.Fatal("commit was reversed", err)
		}
	})
	t.Run("abort and missing commit do not fabricate success", func(t *testing.T) {
		p := newPart(t, r, ownerA)
		prepare(t, r, p, ownerA, "must-rollback")
		finish(t, r, p, shards.AbortPrepared, shards.PreparedAborted)
		finish(t, r, p, shards.AbortPrepared, shards.PreparedAborted)
		runtime := connect(t, f.Nodes[0].RuntimeDSN)
		if _, err := runtime.Exec(ctx, `UPDATE runtime.prepared_gates SET state='OPEN' WHERE state='ABORTED'`); err == nil {
			t.Fatal("runtime could remove abort fence")
		}
		value(t, 0, ownerA, "committed-once")
		if _, err := r.Prepare(ctx, p, func(context.Context, pgx.Tx) error { t.Fatal("aborted command reached effect"); return nil }); !errors.Is(err, shards.ErrPreparedAborted) {
			t.Fatal("stale preparer passed abort fence", err)
		}
		if state, err := r.FinishPrepared(ctx, p, shards.CommitPrepared); state != shards.PreparedAborted || !errors.Is(err, shards.ErrPreparedConflict) {
			t.Fatal("missing participant counted as commit", state, err)
		}
	})

	t.Run("abort fences unknown and late preparers", func(t *testing.T) {
		p := newPart(t, r, ownerA)
		if state, err := r.FinishPrepared(ctx, p, shards.CommitPrepared); state != shards.PreparedAbsent || !errors.Is(err, shards.ErrPreparedMissing) {
			t.Fatal("unknown commit succeeded", state, err)
		}
		finish(t, r, p, shards.AbortPrepared, shards.PreparedAborted)
		if _, err := r.Prepare(ctx, p, func(context.Context, pgx.Tx) error { t.Fatal("late prepare passed fence"); return nil }); !errors.Is(err, shards.ErrPreparedAborted) {
			t.Fatal(err)
		}

		id := uuid.NewString()
		active, _ := r.Participant(id, []string{ownerA}, digest)
		other := preparedRouter(t, f, catalog)
		otherP, _ := other.Participant(id, []string{ownerA}, digest)
		entered, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
		go func() {
			_, err := r.Prepare(ctx, active, func(context.Context, pgx.Tx) error { close(entered); <-release; return nil })
			done <- err
		}()
		<-entered
		_, abortErr := other.FinishPrepared(ctx, otherP, shards.AbortPrepared)
		close(release)
		if prepareErr := <-done; prepareErr != nil {
			t.Fatal(prepareErr)
		}
		if !errors.Is(abortErr, shards.ErrBusy) {
			t.Fatal("in-flight preparer was mistaken for a completed abort", abortErr)
		}
		finish(t, r, active, shards.AbortPrepared, shards.PreparedAborted)
		if _, err := r.Prepare(ctx, active, func(context.Context, pgx.Tx) error { t.Fatal("stale coordinator resurrected aborted work"); return nil }); !errors.Is(err, shards.ErrPreparedAborted) {
			t.Fatal(err)
		}
	})
	t.Run("same GID in another database is never resolved", func(t *testing.T) {
		p := newPart(t, r, ownerA)
		endpoint, err := url.Parse(f.Nodes[0].RuntimeDSN)
		if err != nil {
			t.Fatal("fixture URL")
		}
		endpoint.Path = "/routing_core"
		foreign := connect(t, endpoint.String())
		mustExec(t, foreign, "BEGIN")
		mustExec(t, foreign, "PREPARE TRANSACTION '"+p.TransactionID()+"'")
		defer mustExec(t, foreign, "ROLLBACK PREPARED '"+p.TransactionID()+"'")
		if state, err := r.InspectPrepared(ctx, p); err != nil || state != shards.PreparedAbsent {
			t.Fatal("foreign database prepared state leaked", state, err)
		}
		if _, err := r.FinishPrepared(ctx, p, shards.CommitPrepared); !errors.Is(err, shards.ErrPreparedMissing) {
			t.Fatal("resolved foreign database", err)
		}
	})
	t.Run("wrong digest cannot finalize a prepared effect", func(t *testing.T) {
		id := uuid.NewString()
		p, _ := r.Participant(id, []string{ownerA}, digest)
		prepare(t, r, p, ownerA, "right-binding")
		wrong, _ := r.Participant(id, []string{ownerA}, sha256.Sum256([]byte("changed payload")))
		if _, err := r.FinishPrepared(ctx, wrong, shards.CommitPrepared); !errors.Is(err, shards.ErrPreparedConflict) {
			t.Fatal("wrong digest reached prepare", err)
		}
		value(t, 0, ownerA, "committed-once")
		finish(t, r, p, shards.CommitPrepared, shards.PreparedCommitted)
		if _, err := r.InspectPrepared(ctx, wrong); !errors.Is(err, shards.ErrPreparedConflict) {
			t.Fatal("receipt binding not checked", err)
		}
		if _, err := r.Prepare(ctx, wrong, func(context.Context, pgx.Tx) error { t.Fatal("conflicting receipt reached effect"); return nil }); !errors.Is(err, shards.ErrPreparedConflict) {
			t.Fatal("conflicting prepare", err)
		}
	})
	t.Run("callback failure, panic and cancellation roll back receipt and rows", func(t *testing.T) {
		for _, mode := range []string{"error", "panic", "cancel"} {
			t.Run(mode, func(t *testing.T) {
				p := newPart(t, r, ownerA)
				callCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				func() {
					defer func() {
						if got := recover(); got != nil && mode != "panic" {
							t.Fatal(got)
						}
					}()
					_, err := r.Prepare(callCtx, p, func(ctx context.Context, tx pgx.Tx) error {
						if _, err := tx.Exec(ctx, `UPDATE app.payload SET value='must-rollback' WHERE owner_id=$1`, ownerA); err != nil {
							return err
						}
						if mode == "panic" {
							panic("fixture panic")
						}
						if mode == "cancel" {
							cancel()
							return ctx.Err()
						}
						return errors.New("domain precondition")
					})
					if err == nil {
						t.Fatal("rejected callback prepared")
					}
				}()
				if state, err := r.InspectPrepared(ctx, p); err != nil || state != shards.PreparedAbsent {
					t.Fatal("failed callback retained work", state, err)
				}
				value(t, 0, ownerA, "right-binding")
			})
		}
	})
	t.Run("resolution releases a waiting bucket fence", func(t *testing.T) {
		p := newPart(t, r, ownerA)
		prepare(t, r, p, ownerA, "after-fence")
		done := make(chan error, 1)
		fence := connect(t, f.Nodes[0].AdminDSN)
		go func() {
			_, err := fence.Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=1987`)
			done <- err
		}()
		waitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		for {
			var waiting bool
			if err := admins[0].QueryRow(waitCtx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1 AND wait_event_type='Lock')`, fence.PgConn().PID()).Scan(&waiting); err != nil {
				t.Fatal(err)
			}
			if waiting {
				break
			}
			select {
			case <-waitCtx.Done():
				t.Fatal("fence did not wait")
			case <-time.After(5 * time.Millisecond):
			}
		}
		finish(t, r, p, shards.CommitPrepared, shards.PreparedCommitted)
		if err := <-done; err != nil {
			t.Fatal("fence", err)
		}
		p2 := newPart(t, r, ownerA)
		var gatesBefore, gatesAfter int
		if err := admins[0].QueryRow(ctx, `SELECT count(*) FROM runtime.prepared_gates`).Scan(&gatesBefore); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Prepare(ctx, p2, func(context.Context, pgx.Tx) error { t.Fatal("fenced prepare reached callback"); return nil }); !errors.Is(err, shards.ErrRouteUnavailable) {
			t.Fatal(err)
		}
		if err := admins[0].QueryRow(ctx, `SELECT count(*) FROM runtime.prepared_gates`).Scan(&gatesAfter); err != nil || gatesAfter != gatesBefore {
			t.Fatal("fenced request created new command authority", gatesBefore, gatesAfter, err)
		}
		finish(t, r, p, shards.CommitPrepared, shards.PreparedCommitted)
		mustExec(t, admins[0], `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=1987`)
		value(t, 0, ownerA, "after-fence")
	})
	t.Run("two primaries can finish after coordinator connection loss", func(t *testing.T) {
		id := uuid.NewString()
		a, _ := r.Participant(id, []string{ownerA}, digest)
		b, _ := r.Participant(id, []string{ownerB}, digest)
		prepare(t, r, a, ownerA, "pair-a")
		prepare(t, r, b, ownerB, "pair-b")
		// This is an external durable decision in the fixture, not an automatic
		// SDK coordinator or a claim that the application's social API is wired.
		mustExec(t, admins[0], `CREATE TABLE app.fixture_decision(command_id uuid PRIMARY KEY,decision text CHECK(decision='COMMIT'))`)
		mustExec(t, admins[0], `INSERT INTO app.fixture_decision VALUES($1,'COMMIT')`, id)
		finish(t, r, a, shards.CommitPrepared, shards.PreparedCommitted)
		r.Close()
		r = preparedRouter(root, f, catalog)
		a, _ = r.Participant(id, []string{ownerA}, digest)
		b, _ = r.Participant(id, []string{ownerB}, digest)
		var decision string
		if err := admins[0].QueryRow(ctx, `SELECT decision FROM app.fixture_decision WHERE command_id=$1`, id).Scan(&decision); err != nil || decision != "COMMIT" {
			t.Fatal("decision lost", err)
		}
		finish(t, r, b, shards.CommitPrepared, shards.PreparedCommitted)
		finish(t, r, a, shards.CommitPrepared, shards.PreparedCommitted)
		value(t, 0, ownerA, "pair-a")
		value(t, 1, ownerB, "pair-b")
	})
	t.Run("concurrent finishers and immutable receipts", func(t *testing.T) {
		commandID := uuid.NewString()
		p, _ := r.Participant(commandID, []string{ownerB}, digest)
		prepare(t, r, p, ownerB, "concurrent-once")
		other := preparedRouter(t, f, catalog)
		otherP, _ := other.Participant(commandID, []string{ownerB}, digest)
		var wg sync.WaitGroup
		wg.Go(func() { finish(t, r, p, shards.CommitPrepared, shards.PreparedCommitted) })
		wg.Go(func() { finish(t, other, otherP, shards.CommitPrepared, shards.PreparedCommitted) })
		wg.Wait()
		connection := connect(t, f.Nodes[1].RuntimeDSN)
		for _, statement := range []string{`UPDATE runtime.prepared_receipts SET shard_id='changed'`, `DELETE FROM runtime.prepared_receipts`,
			`DELETE FROM runtime.prepared_gates`,
			`UPDATE runtime.prepared_gates SET binding_hash=decode(repeat('00',32),'hex')`,
			`TRUNCATE runtime.prepared_receipts`, `SELECT * FROM runtime.shard_identity`} {
			if _, err := connection.Exec(ctx, statement); err == nil {
				t.Fatal("runtime could alter receipt or identity")
			}
		}
		registry := prometheus.NewPedanticRegistry()
		registry.MustRegister(r)
		families, err := registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, f := range families {
			if f.GetName() == "memoryplanet_shard_prepared_attempts_total" {
				found = true
			}
		}
		if !found {
			t.Fatal("prepared operations not observable")
		}
	})
	t.Run("epoch and swapped endpoint cannot resolve current work", func(t *testing.T) {
		p := newPart(t, r, ownerA)
		prepare(t, r, p, ownerA, "valid-lineage")
		changed := spec
		changed.RecoveryEpoch = uuid.NewString()
		staleCatalog, err := shards.NewCatalog(changed)
		if err != nil {
			t.Fatal(err)
		}
		stale := preparedRouter(t, f, staleCatalog)
		staleP, _ := stale.Participant(uuid.NewString(), []string{ownerA}, digest)
		if _, err := stale.InspectPrepared(ctx, staleP); !errors.Is(err, shards.ErrRouteUnavailable) {
			t.Fatal("wrong epoch accepted", err)
		}
		swapped := openRouter(t, f, catalog, true)
		wrong, _ := swapped.Participant(uuid.NewString(), []string{ownerA}, digest)
		if _, err := swapped.InspectPrepared(ctx, wrong); !errors.Is(err, shards.ErrRouteUnavailable) {
			t.Fatal("wrong primary accepted", err)
		}
		finish(t, r, p, shards.CommitPrepared, shards.PreparedCommitted)
	})
	for _, admin := range admins {
		var count int
		if err := admin.QueryRow(ctx, `SELECT count(*) FROM pg_prepared_xacts WHERE database=current_database()`).Scan(&count); err != nil || count != 0 {
			t.Fatal("unresolved native prepared work", count, err)
		}
	}
}

func TestPreparedWithUnrelatedPausedPrimary(t *testing.T) {
	f := testkit.SQLShards(t, "routing_prepared")
	catalog, _ := fixtureCatalog(t, f)
	r := preparedRouter(t, f, catalog)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	p, err := r.Participant(uuid.NewString(), []string{ownerB}, sha256.Sum256([]byte("healthy primary")))
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	state, err := r.Prepare(ctx, p, func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE app.payload SET value='independent-prepared' WHERE owner_id=$1`, ownerB)
		return err
	})
	if err != nil || state != shards.PreparedPending {
		t.Fatal(state, err)
	}
	state, err = r.FinishPrepared(ctx, p, shards.CommitPrepared)
	if err != nil || state != shards.PreparedCommitted {
		t.Fatal(state, err)
	}
	t.Logf("Healthy-primary prepare and resolution with unrelated primary paused: %s", time.Since(started))
}
