//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	wire "memoryplanet/contracts/discovery"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/mapread"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

type candidateIndexFixture struct {
	mu        sync.Mutex
	mode      string
	hook      func(context.Context) error
	admins    []*pgxpool.Pool
	owner     string
	calls     int
	generated int
	problems  []string
}

func (i *candidateIndexFixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	i.mu.Lock()
	mode, hook := i.mode, i.hook
	i.calls++
	i.mu.Unlock()
	if r.Method != "POST" || r.URL.Path != "/internal/v1/candidates" {
		http.NotFound(w, r)
		return
	}
	var q wire.CandidateQuery
	if json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&q) != nil || !q.Valid() || q.OwnerID != i.owner {
		http.Error(w, "invalid scoped candidate query", 400)
		return
	}
	for _, db := range i.admins {
		var open int

		if err := db.QueryRow(r.Context(), `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND usename='mp_memories_runtime' AND xact_start IS NOT NULL`).Scan(&open); err != nil {
			http.Error(w, "index observer unavailable", 500)
			return
		}
		if open != 0 && r.Context().Err() == nil {
			i.mu.Lock()
			i.problems = append(i.problems, "SQL root held across a live index RPC")
			i.mu.Unlock()
			http.Error(w, "SQL root held across index RPC", 500)
			return
		}
	}
	if mode == "unavailable" {
		http.Error(w, "temporary index failure", 503)
		return
	}
	if mode == "timeout" {
		<-r.Context().Done()
		return
	}
	rows, err := i.admins[len(i.admins)-1].Query(r.Context(), `SELECT id::text FROM app.memories WHERE owner_id=$1 AND state='PUBLISHED'
  AND CASE WHEN $2::float8<=$4::float8 THEN approved_location && ST_MakeEnvelope($2,$3,$4,$5,4326)
   ELSE approved_location && ST_MakeEnvelope($2,$3,180,$5,4326) OR approved_location && ST_MakeEnvelope(-180,$3,$4,$5,4326) END
  ORDER BY id`, i.owner, q.Bounds.West, q.Bounds.South, q.Bounds.East, q.Bounds.North)
	if err != nil {
		http.Error(w, "candidate source unavailable", 500)
		return
	}
	out := wire.Candidates{Revision: q.Revision, Complete: true, IDs: []string{}}
	for rows.Next() {
		var id string
		if rows.Scan(&id) != nil {
			rows.Close()
			http.Error(w, "candidate source malformed", 500)
			return
		}
		out.IDs = append(out.IDs, id)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		http.Error(w, "candidate source unavailable", 500)
		return
	}
	if hook != nil {
		if err := hook(r.Context()); err != nil {
			http.Error(w, "controlled index scenario failed", 500)
			return
		}
	}
	switch mode {
	case "incomplete":
		out.Complete = false
		out.IDs = out.IDs[:min(1, len(out.IDs))]
	case "nil-ids":
		out.IDs = nil
	case "duplicate":
		out.IDs = append(out.IDs, out.IDs[0])
	}
	i.mu.Lock()
	i.generated++
	i.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}
func (i *candidateIndexFixture) configure(mode string, hook func(context.Context) error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.mode, i.hook = mode, hook
}
func indexTLSFiles(workload string) identitytls.Files {
	folder := filepath.Join(os.Getenv("MP_FIXTURE_DIR"), "pki", workload)
	return identitytls.Files{Certificate: filepath.Join(folder, "cert.pem"), Key: filepath.Join(folder, "key.pem"), CA: filepath.Join(folder, "ca.pem")}
}

func candidateHTTPClient(t *testing.T, workload string) *http.Client {
	t.Helper()
	transport, err := identitytls.Client(indexTLSFiles(workload), "discovery")
	if err != nil {
		t.Fatal(err)
	}
	client := servicehttp.Client(transport)
	t.Cleanup(client.CloseIdleConnections)
	return client
}
func candidateHTTPServer(t *testing.T, fixture *candidateIndexFixture) *httptest.Server {
	t.Helper()
	tls, err := identitytls.Server(indexTLSFiles("discovery"))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(identitytls.Permit(fixture, "memories"))
	server.TLS = tls
	server.StartTLS()
	t.Cleanup(server.Close)
	return server
}
func mapPointCount(items []memory.MapItem) int {
	n := 0
	for _, item := range items {
		n += item.Count
	}
	return n
}

func TestRoutedMapIndex(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_map_index")
	prepareCommandOwners(t, f)
	ctx := t.Context()
	keys := memoryReadKeys()
	bounds := memory.Bounds{West: 69, South: 41, East: 70, North: 42}
	filter := memory.Filter{Owner: "friends", AuthorID: f.b}
	directory := &socialDirectory{inner: commandAuthority(f), admins: f.admins, fail: f.a}
	source := access.Service{Directory: directory, Relations: noCommandRelations{}}
	index := &candidateIndexFixture{admins: routedObserverPools(t, f.source.Nodes), owner: f.b}
	mutation, err := pgx.Connect(ctx, f.source.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mutation.Close(context.Background()) })
	server := candidateHTTPServer(t, index)
	service := mapread.Service{Access: source, Keys: keys, Index: mapread.HTTPIndex{RPC: servicehttp.RPC{HTTP: candidateHTTPClient(t, "memories"), Endpoint: server.URL}},
		Within: func(ctx context.Context, snapshot access.Snapshot, owners []string, fn func(mapread.Repository) error) error {
			request, err := f.reads.MapRequest(snapshot, owners)
			if err != nil {
				return err
			}
			return fn(request)
		}}
	read := func(t *testing.T) []memory.MapItem {
		t.Helper()
		items, err := service.Read(ctx, f.actor, filter, bounds, 7)
		if err != nil {
			t.Fatal(err)
		}
		return items
	}
	t.Run("actual_mTLS_index_RPC_closes_SQL_and_reads_only_selected_owner", func(t *testing.T) {
		if n := mapPointCount(read(t)); n != 23 {
			t.Fatal("wrong primary or partial hint", n)
		}
		index.mu.Lock()
		generated, problems := index.generated, slices.Clone(index.problems)
		index.mu.Unlock()
		if generated != 1 || len(problems) != 0 {
			t.Fatal("first read silently fell back instead of exercising the index", generated, problems)
		}
		directory.mu.Lock()
		calls := slices.Clone(directory.calls)
		directory.mu.Unlock()
		for _, ids := range calls {
			if len(ids) > 2 || slices.Contains(ids, f.a) || slices.Contains(ids, f.hidden) {
				t.Fatal("unrelated Identity owner fetched", ids)
			}
		}
		client := candidateHTTPClient(t, "web-bff")
		response, err := client.Post(server.URL+"/internal/v1/candidates", "application/json", nil)
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		if response.StatusCode != 403 {
			t.Fatal("public gateway called private index", response.StatusCode)
		}
	})
	t.Run("incomplete_malformed_unavailable_and_timed_out_index_fall_back_to_full_PG", func(t *testing.T) {
		for _, mode := range []string{"incomplete", "nil-ids", "duplicate", "unavailable", "timeout"} {
			index.configure(mode, nil)
			if n := mapPointCount(read(t)); n != 23 {
				t.Fatal("bad optional index hid points", mode, n)
			}
		}
		index.configure("", nil)
	})
	t.Run("direct_adapter_rejects_malformed_and_stale_candidate_envelopes", func(t *testing.T) {
		revision, err := f.reads.SpatialRevision(ctx, f.fresh(), f.b)
		if err != nil {
			t.Fatal(err)
		}
		base := wire.Candidates{Revision: revision, Complete: true, IDs: slices.Clone(f.records[f.b])}
		for _, change := range []func(*wire.Candidates){
			func(p *wire.Candidates) { p.Complete = false; p.IDs = p.IDs[:1] },
			func(p *wire.Candidates) { p.IDs = nil }, func(p *wire.Candidates) { p.IDs = []string{"invalid"} },
			func(p *wire.Candidates) { p.IDs = append(p.IDs, p.IDs[0]) }, func(p *wire.Candidates) { p.IDs = make([]string, wire.CandidateLimit+1) },
			func(p *wire.Candidates) { p.Generation++ }, func(p *wire.Candidates) { p.Revision.Revision++ },
			func(p *wire.Candidates) { p.RecoveryEpoch = uuid.NewString() }, func(p *wire.Candidates) { p.OwnerID = f.a },
		} {
			proof := base
			proof.IDs = slices.Clone(base.IDs)
			change(&proof)
			items, err := f.reads.MapCandidates(ctx, f.fresh(), []string{f.b}, filter, bounds, 7, keys, &proof)
			if err != nil || mapPointCount(items) != 23 {
				t.Fatal("invalid proof became partial result", proof, err)
			}
		}
		// Exercise NULL-vs-empty filtering as a controlled trusted-index result.
		empty := wire.Candidates{Revision: revision, Complete: true, IDs: []string{}}
		items, err := f.reads.MapCandidates(ctx, f.fresh(), []string{f.b}, filter, bounds, 7, keys, &empty)
		if err != nil || len(items) != 0 {
			t.Fatal("complete empty proof became full scan", items, err)
		}
	})
	t.Run("request_scope_cannot_switch_actor_owner_or_mutate_selected_owners", func(t *testing.T) {
		owners := []string{f.b}
		request, err := f.reads.MapRequest(f.fresh(), owners)
		if err != nil {
			t.Fatal(err)
		}
		owners[0] = f.a
		if _, err = request.SpatialRevision(ctx, f.a); fault.Code(err) != "resource_not_found" {
			t.Fatal("unselected revision disclosed", err)
		}
		if _, err = request.SpatialRevision(ctx, f.b); err != nil {
			t.Fatal("caller mutated bound owners", err)
		}
		if _, err = request.MapCandidates(ctx, f.b, filter, bounds, 7, keys, nil); fault.Code(err) != "authentication_required" {
			t.Fatal("bound actor replaced", err)
		}
	})
	t.Run("map_blocks_if_fresh_identity_facts_disappear_after_index_reply", func(t *testing.T) {
		for _, partial := range []bool{false, true} {
			mode := "identity_unavailable"
			if partial {
				mode = "incomplete_identity_batch"
			}
			t.Run(mode, func(t *testing.T) {
				index.mu.Lock()
				before := index.generated
				index.mu.Unlock()
				directory.mu.Lock()
				requests := len(directory.calls)
				directory.mu.Unlock()
				index.configure("", func(context.Context) error {
					directory.mu.Lock()
					defer directory.mu.Unlock()
					if partial {
						directory.omit = f.b
					} else {
						directory.fail = f.b
					}
					return nil
				})
				t.Cleanup(func() {
					index.configure("", nil)
					directory.mu.Lock()
					directory.fail, directory.omit = f.a, ""
					directory.mu.Unlock()
				})
				call, roots := countMapRoots(ctx)
				items, err := service.Read(call, f.actor, filter, bounds, 7)
				if fault.Code(err) != "dependency_unavailable" || len(items) != 0 || roots.Load() != 1 {
					t.Fatal("a completed index reply bypassed a missing Identity refresh", len(items), roots.Load(), err)
				}
				index.mu.Lock()
				issued := index.generated - before
				index.mu.Unlock()
				directory.mu.Lock()
				batches := slices.Clone(directory.calls[requests:])
				directory.mu.Unlock()
				if issued != 1 || len(batches) != 2 {
					t.Fatal("expected one complete index reply and two Identity checks", issued, len(batches))
				}
				for _, batch := range batches {
					if len(batch) != 2 || !slices.Contains(batch, f.actor) || !slices.Contains(batch, f.b) {
						t.Fatal("an indexed map read requested unrelated owners", batch)
					}
				}
			})
		}
	})
	t.Run("primary_revision_advance_during_RPC_cannot_hide_new_points", func(t *testing.T) {
		var changed atomic.Bool
		index.configure("", func(ctx context.Context) error {
			if !changed.CompareAndSwap(false, true) {
				return nil
			}
			tx, err := mutation.Begin(ctx)
			if err != nil {
				return err
			}
			defer tx.Rollback(context.Background())
			if _, err = tx.Exec(ctx, `INSERT INTO app.memories(id,owner_id,access_category_id,state,title,approved_location,location_source,created_by)
    VALUES($1,$2,$3,'PUBLISHED','New authoritative point',ST_SetSRID(ST_Point(69.26,41.31),4326),'MANUAL',$2)`, uuid.NewString(), f.b, f.categories[f.b]); err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, `UPDATE app.owner_revisions SET spatial_revision=spatial_revision+1 WHERE owner_id=$1`, f.b); err != nil {
				return err
			}
			return tx.Commit(ctx)
		})
		if n := mapPointCount(read(t)); n != 24 || !changed.Load() {
			t.Fatal("obsolete proof hid a new record", n, changed.Load())
		}
		index.configure("", nil)
	})
	t.Run("current_ACL_is_rechecked_even_when_the_index_revision_stays_equal", func(t *testing.T) {
		index.configure("", func(ctx context.Context) error {
			_, err := mutation.Exec(ctx, `DELETE FROM app.category_group_grants WHERE owner_id=$1`, f.b)
			return err
		})
		t.Cleanup(func() {
			index.configure("", nil)
			_, err := f.admins[1].Exec(context.Background(), `INSERT INTO app.category_group_grants(owner_id,category_id,group_id)
   SELECT owner_id,$2,id FROM app.audience_groups WHERE owner_id=$1`, f.b, f.categories[f.b])
			if err != nil {
				t.Error(err)
			}
		})
		if n := mapPointCount(read(t)); n != 0 {
			t.Fatal("fresh index bypassed revocation", n)
		}
	})
	t.Run("missing_mandatory_revision_or_fenced_primary_is_not_optional_index_failure", func(t *testing.T) {
		var revision int64
		if err := f.admins[1].QueryRow(ctx, `DELETE FROM app.owner_revisions WHERE owner_id=$1 RETURNING spatial_revision`, f.b).Scan(&revision); err != nil {
			t.Fatal(err)
		}
		_, err := f.reads.SpatialRevision(ctx, f.fresh(), f.b)
		if fault.Code(err) != "dependency_unavailable" {
			t.Fatal("missing metadata became successful fallback", err)
		}
		if _, err = f.admins[1].Exec(ctx, `INSERT INTO app.owner_revisions(owner_id,spatial_revision) VALUES($1,$2)`, f.b, revision); err != nil {
			t.Fatal(err)
		}
		route, _ := f.catalog.Owner(f.b)
		if _, err = f.admins[1].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		defer f.admins[1].Exec(context.Background(), `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, route.Bucket)
		items, err := service.Read(ctx, f.actor, filter, bounds, 7)
		if fault.Code(err) != "dependency_unavailable" || len(items) != 0 {
			t.Fatal("fenced authority became optional fallback", items, err)
		}
	})
	t.Run("complete_hint_keeps_all_dense_points_through_grid_coarsening", func(t *testing.T) {
		if _, err := f.admins[1].Exec(ctx, `INSERT INTO app.memories(id,owner_id,access_category_id,state,title,approved_location,location_source,created_by)
   SELECT gen_random_uuid(),$1,$2,'PUBLISHED','Index dense fixture',ST_SetSRID(ST_Point(-170+i*0.6,-70+(i%140)),4326),'MANUAL',$1
   FROM generate_series(1,531) AS i`, f.b, f.categories[f.b]); err != nil {
			t.Fatal(err)
		}
		if _, err := f.admins[1].Exec(ctx, `UPDATE app.owner_revisions SET spatial_revision=spatial_revision+1 WHERE owner_id=$1`, f.b); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, err := f.admins[1].Exec(context.Background(), `DELETE FROM app.memories WHERE owner_id=$1 AND title='Index dense fixture'`, f.b)
			if err != nil {
				t.Error(err)
			}
			_, err = f.admins[1].Exec(context.Background(), `UPDATE app.owner_revisions SET spatial_revision=spatial_revision+1 WHERE owner_id=$1`, f.b)
			if err != nil {
				t.Error(err)
			}
		})
		revision, err := f.reads.SpatialRevision(ctx, f.fresh(), f.b)
		if err != nil {
			t.Fatal(err)
		}
		proof := wire.Candidates{Revision: revision, Complete: true, IDs: []string{}}
		rows, err := f.admins[1].Query(ctx, `SELECT id::text FROM app.memories WHERE owner_id=$1 AND state='PUBLISHED' ORDER BY id`, f.b)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var id string
			if rows.Scan(&id) != nil {
				rows.Close()
				t.Fatal("fixture candidate row malformed")
			}
			proof.IDs = append(proof.IDs, id)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		call, roots := countMapRoots(ctx)
		items, err := f.reads.MapCandidates(call, f.fresh(), []string{f.b}, filter, memory.Bounds{West: -180, South: -90, East: 180, North: 90}, 25, keys, &proof)
		t.Log("dense map owner SQL roots", roots.Load(), "elapsed", time.Since(started))
		if err != nil || mapPointCount(items) != 555 {
			logMapReadFailure(t, started, err)
			t.Fatal("coarsening clipped complete hinted points", mapPointCount(items), err)
		}
		raw, _ := json.Marshal(items)
		if len(items) > 500 || len(raw)+1024 > memory.MapBodyBudgetBytes {
			t.Fatal("wire bound exceeded", len(items), len(raw))
		}
		t.Logf("Complete hint retained %d points in %d adaptive cells, %s", mapPointCount(items), len(items), time.Since(started))
	})

}

func TestMapIndexWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_memories_map_index")
	_, router := memoryReadRouter(t, fixture, 1)
	reads, _ := postgres.NewRoutedReads(router)
	db, err := pgx.Connect(t.Context(), fixture.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	owner := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	inner := &commandDirectory{statuses: map[string]identity.AccountStatus{owner: {ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true, Handle: "read_" + owner[:8], DisplayName: "Healthy owner", Avatar: "planet-sage"}}}
	directory := &socialDirectory{inner: inner, admins: []*pgx.Conn{db}}
	index := &candidateIndexFixture{admins: routedObserverPools(t, fixture.Nodes[1:]), owner: owner}
	server := candidateHTTPServer(t, index)
	source := mapread.Service{Access: access.Service{Directory: directory, Relations: noCommandRelations{}}, Keys: memoryReadKeys(),
		Index: mapread.HTTPIndex{RPC: servicehttp.RPC{HTTP: candidateHTTPClient(t, "memories"), Endpoint: server.URL}},
		Within: func(ctx context.Context, snapshot access.Snapshot, owners []string, fn func(mapread.Repository) error) error {
			repo, err := reads.MapRequest(snapshot, owners)
			if err != nil {
				return err
			}
			return fn(repo)
		}}
	started := time.Now()
	items, err := source.Read(t.Context(), owner, memory.Filter{Owner: "me", AuthorID: owner}, memory.Bounds{West: 69, South: 41, East: 70, North: 42}, 7)
	if err != nil || mapPointCount(items) != 24 {
		t.Fatal("healthy indexed map depended on A", items, err)
	}
	t.Logf("Healthy B indexed map over real mTLS with A physically paused: %s", time.Since(started))
}
