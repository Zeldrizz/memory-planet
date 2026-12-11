//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/memories/migrations"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

type memoryReadFixture struct {
	source              testkit.SQLShardFixture
	catalog             *shards.Catalog
	router              *shards.Router
	reads               *postgres.RoutedReads
	admins              []*pgx.Conn
	actor, a, b, hidden string
	records             map[string][]string
	categories          map[string]string
	snapshot            access.Snapshot
}

func memoryReadKeys() security.Keyring {
	return security.Keyring{Current: "reads", Keys: map[string][]byte{"reads": bytes.Repeat([]byte{7}, 32)}}
}

func memoryReadRouter(t *testing.T, source testkit.SQLShardFixture, version int64) (*shards.Catalog, *shards.Router) {
	t.Helper()
	return memoryReadRouterWithLimit(t, source, version, 4)
}

func memoryReadRouterWithLimit(t *testing.T, source testkit.SQLShardFixture, version int64, maxConnections int32) (*shards.Catalog, *shards.Router) {
	t.Helper()
	spec := shards.Spec{Format: 1, Service: "memories", MapVersion: version, RecoveryEpoch: source.Epoch,
		Shards:     []shards.Endpoint{{ID: "shard-a", DSNFile: "a.dsn"}, {ID: "shard-b", DSNFile: "b.dsn"}},
		Placements: []shards.Placement{{First: 0, Last: 2047, ShardID: "shard-a", Generation: 1}, {First: 2048, Last: 4095, ShardID: "shard-b", Generation: 1}}}
	directory := t.TempDir()
	for i, node := range source.Nodes {
		if err := os.WriteFile(filepath.Join(directory, spec.Shards[i].DSNFile), []byte(node.RuntimeDSN), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, "catalog.json")
	if err = os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	catalog, directory, err := shards.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	options := shards.DefaultOptions()
	options.MaxConnsPerShard = maxConnections
	options.TransactionGuard = observeMapRoot
	router, err := shards.Open(t.Context(), catalog, directory, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(router.Close)
	return catalog, router
}

func readOwner(t *testing.T, catalog *shards.Catalog, shard string) string {
	t.Helper()
	for range 10000 {
		owner := uuid.NewString()
		route, err := catalog.Owner(owner)
		if err != nil {
			t.Fatal(err)
		}
		if route.ShardID == shard {
			return owner
		}
	}
	t.Fatal("could not select fixture owner")
	return ""
}

func memoryReadsFixture(t *testing.T) memoryReadFixture {
	t.Helper()
	return memoryReadsFixtureFor(t, "mp_memories")
}

func memoryReadsFixtureFor(t *testing.T, database string) memoryReadFixture {
	t.Helper()
	source := testkit.SQLShards(t, database)
	catalog, router := memoryReadRouter(t, source, 1)
	f := memoryReadFixture{source: source, catalog: catalog, router: router, records: map[string][]string{}, categories: map[string]string{}}
	f.actor = readOwner(t, catalog, "shard-a")
	f.a = readOwner(t, catalog, "shard-a")
	f.b = "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	if route, _ := catalog.Owner(f.b); route.ShardID != "shard-b" {
		t.Fatal("healthy B fixture mismatch")
	}
	f.hidden = readOwner(t, catalog, "shard-a")
	f.snapshot = access.Snapshot{Actor: f.actor, CheckedAt: time.Now()}
	for _, owner := range []string{f.actor, f.a, f.b, f.hidden} {
		f.categories[owner] = uuid.NewString()
		f.snapshot.Statuses = append(f.snapshot.Statuses, identity.AccountStatus{ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true})
		f.snapshot.Profiles = append(f.snapshot.Profiles, identity.ProfileCard{ID: owner, Handle: "read_" + owner[:8], DisplayName: "Owner " + owner[:8], Avatar: "planet-sage", Version: 1})
	}
	for _, node := range source.Nodes {
		if err := migrations.Apply(t.Context(), node.MigrationDSN); err != nil {
			t.Fatal(err)
		}
		if err := shards.Initialize(t.Context(), node.MigrationDSN, catalog, node.ID); err != nil {
			t.Fatal(err)
		}
		db, err := pgx.Connect(t.Context(), node.AdminDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close(context.Background()) })
		f.admins = append(f.admins, db)
		for _, status := range f.snapshot.Statuses {
			if _, err = db.Exec(t.Context(), `INSERT INTO app.subjects(id,state,generation,version,provisioned) VALUES($1,'ACTIVE',1,1,true)`, status.ID); err != nil {
				t.Fatal(err)
			}
			if _, err = db.Exec(t.Context(), `INSERT INTO app.access_categories(id,owner_id,name,normalized_name) VALUES($1,$2,'Shared','shared')`, f.categories[status.ID], status.ID); err != nil {
				t.Fatal(err)
			}
			if status.ID == f.actor {
				continue
			}
			if _, err = db.Exec(t.Context(), `INSERT INTO app.friendships(user_low_id,user_high_id,requested_by,state,accepted_at)
                VALUES(least($1::uuid,$2::uuid),greatest($1::uuid,$2::uuid),$1,'ACCEPTED',now());`, f.actor, status.ID); err != nil {
				t.Fatal(err)
			}
			group := uuid.NewString()
			if _, err = db.Exec(t.Context(), `INSERT INTO app.audience_groups(id,owner_id,name,normalized_name) VALUES($1,$2,'Readers','readers')`, group, status.ID); err != nil {
				t.Fatal(err)
			}
			if _, err = db.Exec(t.Context(), `INSERT INTO app.audience_group_members(owner_id,group_id,member_user_id) VALUES($1,$2,$3)`, status.ID, group, f.actor); err != nil {
				t.Fatal(err)
			}
			if _, err = db.Exec(t.Context(), `INSERT INTO app.category_group_grants(owner_id,category_id,group_id) VALUES($1,$2,$3)`, status.ID, f.categories[status.ID], group); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, owner := range []string{f.actor, f.a, f.b, f.hidden} {
		route, _ := catalog.Owner(owner)
		index := 0
		if route.ShardID == "shard-b" {
			index = 1
		}
		for n := range 23 {
			id := uuid.NewString()
			f.records[owner] = append(f.records[owner], id)
			if _, err := f.admins[index].Exec(t.Context(), `INSERT INTO app.memories(id,owner_id,access_category_id,state,title,body_markdown,approved_location,location_source,created_at,created_by)
                VALUES($1,$2,$3,'PUBLISHED',$4,$5,ST_SetSRID(ST_Point(69.25,41.31),4326),'MANUAL',$6,$2)`,
				id, owner, f.categories[owner], "Record "+owner[:8], strings.Repeat("Я", 800), time.Date(2026, 1, 1, 12, 0, n, 0, time.UTC)); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Historical copies and unrelated owners must not widen a selected primary.
	if _, err := f.admins[0].Exec(t.Context(), `INSERT INTO app.memories(id,owner_id,access_category_id,state,title,approved_location,location_source,created_at)
        VALUES($1,$2,$3,'PUBLISHED','Stale misplaced copy',ST_SetSRID(ST_Point(1,1),4326),'MANUAL','2026-01-01T12:00:00Z')`, f.records[f.b][0], f.b, f.categories[f.b]); err != nil {
		t.Fatal(err)
	}
	var err error
	f.reads, err = postgres.NewRoutedReads(router)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func (f memoryReadFixture) fresh() access.Snapshot {
	out := f.snapshot
	out.CheckedAt = time.Now()
	out.Statuses = slices.Clone(out.Statuses)
	out.Profiles = slices.Clone(out.Profiles)
	return out
}

func TestRoutedMemoryReads(t *testing.T) {
	f := memoryReadsFixture(t)
	ctx := t.Context()
	t.Run("explicit_owner_and_viewer_projection", func(t *testing.T) {
		record, err := f.reads.Memory(ctx, f.fresh(), f.b, f.records[f.b][0])
		if err != nil || record.OwnerID != f.b || record.Title == "Stale misplaced copy" || record.CanEdit || record.OwnerName == "" {
			t.Fatal("wrong primary or viewer projection", record, err)
		}
		if _, err = f.reads.Memory(ctx, f.fresh(), f.a, f.records[f.b][0]); fault.Code(err) != "resource_not_found" {
			t.Fatal("owner substitution disclosed retained copy", err)
		}
	})
	t.Run("bounded_merged_pages_and_cursor_binding", func(t *testing.T) {
		owners := []string{f.b, f.a, f.a}
		var cursor string
		seen := map[string]bool{}
		var previous *memory.Summary
		for pages := 0; pages < 20; pages++ {
			page, err := f.reads.ListMemories(ctx, f.fresh(), owners, memory.Filter{Owner: "friends"}, 7, cursor, memoryReadKeys())
			if err != nil {
				t.Fatal(err)
			}
			for i := range page.Items {
				item := page.Items[i]
				if seen[item.ID] || item.OwnerID != f.a && item.OwnerID != f.b || item.BodyExcerpt != strings.Repeat("Я", 280) {
					t.Fatal("partial/unscoped/duplicate list", item)
				}
				if previous != nil && (previous.CreatedAt.Before(item.CreatedAt) || previous.CreatedAt.Equal(item.CreatedAt) && previous.ID <= item.ID) {
					t.Fatal("merge order not stable")
				}
				seen[item.ID] = true
				previous = &item
			}
			if page.NextCursor == "" {
				break
			}
			if cursor == "" {
				if _, err = f.reads.ListMemories(ctx, f.fresh(), []string{f.a}, memory.Filter{Owner: "friends"}, 7, page.NextCursor, memoryReadKeys()); fault.Code(err) != "invalid_cursor" {
					t.Fatal("owner selection cursor not bound", err)
				}
				if _, err = f.reads.ListMemories(ctx, f.fresh(), owners, memory.Filter{Owner: "me"}, 7, page.NextCursor, memoryReadKeys()); fault.Code(err) != "invalid_cursor" {
					t.Fatal("filter cursor not bound", err)
				}
				_, router := memoryReadRouter(t, f.source, 2)
				updated, _ := postgres.NewRoutedReads(router)
				if _, err = updated.ListMemories(ctx, f.fresh(), owners, memory.Filter{Owner: "friends"}, 7, page.NextCursor, memoryReadKeys()); fault.Code(err) != "invalid_cursor" {
					t.Fatal("map version cursor not bound", err)
				}
			}
			cursor = page.NextCursor
		}
		if len(seen) != 46 {
			t.Fatal("lost records or retained-copy duplication", len(seen))
		}
	})
	t.Run("fresh_facts_and_deletion", func(t *testing.T) {
		snapshot := f.fresh()
		snapshot.Statuses = snapshot.Statuses[:1]
		if _, err := f.reads.Memory(ctx, snapshot, f.b, f.records[f.b][0]); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("missing owner fact accepted", err)
		}
		snapshot = f.fresh()
		snapshot.CheckedAt = time.Now().Add(-6 * time.Second)
		if _, err := f.reads.Memory(ctx, snapshot, f.b, f.records[f.b][0]); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("stale snapshot accepted", err)
		}
		snapshot = f.fresh()
		snapshot.Statuses = append(snapshot.Statuses, snapshot.Statuses[0])
		if _, err := f.reads.Memory(ctx, snapshot, f.b, f.records[f.b][0]); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("ambiguous facts accepted", err)
		}
		snapshot = f.fresh()
		for i := range snapshot.Statuses {
			if snapshot.Statuses[i].ID == f.b {
				snapshot.Statuses[i].State = "INVALID"
			}
		}
		if _, err := f.reads.Memory(ctx, snapshot, f.b, f.records[f.b][0]); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("invalid lifecycle state accepted", err)
		}
		snapshot = f.fresh()
		for i := range snapshot.Statuses {
			if snapshot.Statuses[i].ID == f.b {
				snapshot.Statuses[i].Blocked = true
			}
		}
		if _, err := f.reads.Memory(ctx, snapshot, f.b, f.records[f.b][0]); err != nil {
			t.Fatal("owner login block revoked otherwise valid sharing", err)
		}
		snapshot = f.fresh()
		for i := range snapshot.Statuses {
			if snapshot.Statuses[i].ID == f.b {
				snapshot.Statuses[i].State = "DELETED"
			}
		}
		if _, err := f.reads.Memory(ctx, snapshot, f.b, f.records[f.b][0]); fault.Code(err) != "resource_not_found" {
			t.Fatal("deleted owner remained readable", err)
		}
	})
	t.Run("more_than_one_sql_owner_batch", func(t *testing.T) {
		snapshot := f.fresh()
		owners := []string{f.a}
		for range 210 {
			owner := readOwner(t, f.catalog, "shard-a")
			owners = append(owners, owner)
			snapshot.Statuses = append(snapshot.Statuses, identity.AccountStatus{ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true})
		}
		page, err := f.reads.ListMemories(ctx, snapshot, owners, memory.Filter{Owner: "friends"}, 100, "", memoryReadKeys())
		if err != nil || len(page.Items) != 23 {
			t.Fatal("SQL owner batches were truncated or unbounded", len(page.Items), err)
		}
	})
	t.Run("connection_failure_is_unavailable", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		address := listener.Addr().String()
		_ = listener.Close()
		source := f.source
		source.Nodes = slices.Clone(source.Nodes)
		endpoint, err := url.Parse(source.Nodes[1].RuntimeDSN)
		if err != nil {
			t.Fatal("invalid private fixture endpoint")
		}
		endpoint.Host = address
		source.Nodes[1].RuntimeDSN = endpoint.String()
		_, router := memoryReadRouter(t, source, 1)
		reads, _ := postgres.NewRoutedReads(router)
		if _, err = reads.Memory(ctx, f.fresh(), f.b, f.records[f.b][0]); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("transport failure became an internal error", err)
		}
	})
	t.Run("recheck_relationship_after_previous_read", func(t *testing.T) {
		if _, err := f.admins[1].Exec(ctx, `DELETE FROM app.category_group_grants WHERE owner_id=$1`, f.b); err != nil {
			t.Fatal(err)
		}
		if _, err := f.reads.Memory(ctx, f.fresh(), f.b, f.records[f.b][0]); fault.Code(err) != "resource_not_found" {
			t.Fatal("revoked grant retained", err)
		}
		page, err := f.reads.ListMemories(ctx, f.fresh(), []string{f.a, f.b}, memory.Filter{Owner: "friends"}, 100, "", memoryReadKeys())
		if err != nil || len(page.Items) != 23 {
			t.Fatal("revocation not reflected in merged list", len(page.Items), err)
		}
		if _, err = f.admins[1].Exec(ctx, `INSERT INTO app.category_group_grants(owner_id,category_id,group_id)
            SELECT owner_id,$2,id FROM app.audience_groups WHERE owner_id=$1`, f.b, f.categories[f.b]); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("fenced_bucket_fails_complete_page", func(t *testing.T) {
		route, _ := f.catalog.Owner(f.b)
		if _, err := f.admins[1].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		page, err := f.reads.ListMemories(ctx, f.fresh(), []string{f.a, f.b}, memory.Filter{Owner: "friends"}, 10, "", memoryReadKeys())
		if fault.Code(err) != "dependency_unavailable" || len(page.Items) != 0 {
			t.Fatal("partial success escaped a fenced owner", page, err)
		}
		if _, err = f.admins[1].Exec(ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
	})
	t.Log("Real two-primary Memories reads preserved explicit owner routing, viewer projection, bounded merged cursor pages, fresh grants and fail-closed fencing")
}

func TestMemoryReadsWithUnrelatedPausedPrimary(t *testing.T) {
	source := testkit.SQLShards(t, "mp_memories")
	_, router := memoryReadRouter(t, source, 1)
	reads, err := postgres.NewRoutedReads(router)
	if err != nil {
		t.Fatal(err)
	}
	owner := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	snapshot := access.Snapshot{Actor: owner, CheckedAt: time.Now(), Statuses: []identity.AccountStatus{{ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true}}}
	started := time.Now()
	page, err := reads.ListMemories(t.Context(), snapshot, []string{owner}, memory.Filter{Owner: "me"}, 10, "", memoryReadKeys())
	if err != nil || len(page.Items) != 10 {
		t.Fatal("healthy B read depended on A", len(page.Items), err)
	}
	t.Logf("Healthy Memories B page completed in %s with A physically paused", time.Since(started))
	snapshot.CheckedAt = time.Now()
	// A is a required participant here: no subset of B may masquerade as success.
	a := readOwner(t, router.Catalog(), "shard-a")
	snapshot.Statuses = append(snapshot.Statuses, identity.AccountStatus{ID: a, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true})
	ctx, cancel := context.WithTimeout(t.Context(), 700*time.Millisecond)
	defer cancel()
	page, err = reads.ListMemories(ctx, snapshot, []string{owner, a}, memory.Filter{Owner: "all"}, 10, "", memoryReadKeys())
	if fault.Code(err) != "dependency_unavailable" || len(page.Items) != 0 {
		t.Fatal("required unavailable primary returned partial success", page, err)
	}
}
