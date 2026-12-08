//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/testkit"
)

func TestRoutedMapReads(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_map")
	ctx := t.Context()
	owners := []string{f.b, f.a, f.a}
	filter := memory.Filter{Owner: "friends"}
	bounds := memory.Bounds{West: 69, South: 41, East: 70, North: 42}
	keys := memoryReadKeys()
	assets := map[string]string{}
	newestID, newestAsset := "", ""
	for index, owner := range []string{f.a, f.b} {
		db := f.admins[index]
		if _, err := db.Exec(ctx, `UPDATE app.memories SET approved_location=ST_SetSRID(ST_Point($2,41.31),4326) WHERE owner_id=$1`, owner, 69.25+float64(index)/10000); err != nil {
			t.Fatal(err)
		}
		for n, id := range f.records[owner] {
			asset, variant := uuid.NewString(), uuid.NewString()
			raw, _ := json.Marshal(map[string]any{"variants": []map[string]string{{"id": variant, "role": "THUMBNAIL"}}})
			if _, err := db.Exec(ctx, `INSERT INTO app.attachment_slots
    (id,owner_id,memory_id,state,kind,display_name,position,memory_generation,owner_generation,descriptor)
    VALUES($1,$2,$3,'READY','IMAGE','Fixture',0,1,1,$4)`, asset, owner, id, raw); err != nil {
				t.Fatal(err)
			}
			assets[asset] = id
			if n == 22 && id > newestID {
				newestID, newestAsset = id, asset
			}
		}
	}
	read := func() []memory.MapItem {
		t.Helper()
		items, err := f.reads.MapMemories(ctx, f.fresh(), owners, filter, bounds, 7, keys)
		if err != nil {
			t.Fatal(err)
		}
		return items
	}
	var token string
	t.Run("one_global_cell_has_full_count_centroid_and_newest_cover", func(t *testing.T) {
		items := read()
		if len(items) != 1 || items[0].Type != "cluster" || items[0].Count != 46 || items[0].ID != "" || items[0].OwnerID != "" || len(items[0].Previews) != 1 || items[0].Previews[0].AssetID != newestAsset {
			t.Fatal("per-primary cluster or cover escaped", items)
		}
		if math.Abs(items[0].Lon-69.25005) > 1e-8 || math.Abs(items[0].Lat-41.31) > 1e-8 || items[0].Bounds.West != 69.25 || items[0].Bounds.East != 69.2501 {
			t.Fatal("incorrect weighted aggregate", items[0])
		}
		token = items[0].Token
	})
	t.Run("expansion_and_covers_visit_all_members_without_duplicates", func(t *testing.T) {
		ids, seenAssets := map[string]bool{}, map[string]bool{}
		cursor := ""
		for pages := 0; pages < 20; pages++ {
			page, err := f.reads.ExpandCluster(ctx, f.fresh(), owners, token, cursor, 7, keys)
			if err != nil {
				t.Fatal(err)
			}
			for _, item := range page.Items {
				if ids[item.ID] || item.OwnerID != f.a && item.OwnerID != f.b {
					t.Fatal("duplicate or foreign expansion", item)
				}
				ids[item.ID] = true
			}
			cursor = page.NextCursor
			if cursor == "" {
				break
			}
		}
		if len(ids) != 46 {
			t.Fatal("partial expansion", len(ids))
		}
		cursor = ""
		for pages := 0; pages < 20; pages++ {
			page, err := f.reads.ClusterPreviews(ctx, f.fresh(), owners, token, cursor, 7, keys)
			if err != nil {
				t.Fatal(err)
			}
			for _, item := range page.Items {
				if assets[item.AssetID] == "" || seenAssets[item.AssetID] {
					t.Fatal("unscoped or duplicate cover", item)
				}
				seenAssets[item.AssetID] = true
			}
			if cursor == "" && page.NextCursor != "" {
				if _, err = f.reads.ExpandCluster(ctx, f.fresh(), owners, token, page.NextCursor, 7, keys); fault.Code(err) != "invalid_cursor" {
					t.Fatal("cover cursor reused as summary", err)
				}
			}
			cursor = page.NextCursor
			if cursor == "" {
				break
			}
		}
		if len(seenAssets) != 46 {
			t.Fatal("partial covers", len(seenAssets))
		}
	})
	t.Run("cluster_token_binds_actor_owners_and_catalogue", func(t *testing.T) {
		if _, err := f.reads.ExpandCluster(ctx, f.fresh(), []string{f.a}, token, "", 7, keys); fault.Code(err) != "invalid_cursor" {
			t.Fatal("owner selection changed", err)
		}
		other := f.fresh()
		other.Actor = f.b
		if _, err := f.reads.ExpandCluster(ctx, other, owners, token, "", 7, keys); fault.Code(err) != "invalid_cursor" {
			t.Fatal("actor substitution", err)
		}
		_, router := memoryReadRouter(t, f.source, 2)
		reads, _ := postgres.NewRoutedReads(router)
		if _, err := reads.ExpandCluster(ctx, f.fresh(), owners, token, "", 7, keys); fault.Code(err) != "invalid_cursor" {
			t.Fatal("catalogue substitution", err)
		}
		if _, err := f.reads.ExpandCluster(ctx, f.fresh(), owners, token+"x", "", 7, keys); fault.Code(err) != "invalid_cursor" {
			t.Fatal("tampered token", err)
		}
	})
	t.Run("old_cluster_rechecks_current_acl", func(t *testing.T) {
		if _, err := f.admins[1].Exec(ctx, `DELETE FROM app.category_group_grants WHERE owner_id=$1`, f.b); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, err := f.admins[1].Exec(context.Background(), `INSERT INTO app.category_group_grants(owner_id,category_id,group_id)
   SELECT owner_id,$2,id FROM app.audience_groups WHERE owner_id=$1`, f.b, f.categories[f.b])
			if err != nil {
				t.Error(err)
			}
		})
		items := read()
		if len(items) != 1 || items[0].Count != 23 {
			t.Fatal("revoked points affected aggregate", items)
		}
		page, err := f.reads.ExpandCluster(ctx, f.fresh(), owners, token, "", 100, keys)
		if err != nil || len(page.Items) != 23 {
			t.Fatal("old token preserved revoked grant", len(page.Items), err)
		}
		covers, err := f.reads.ClusterPreviews(ctx, f.fresh(), owners, token, "", 100, keys)
		if err != nil || len(covers.Items) != 23 {
			t.Fatal("old token preserved revoked cover", len(covers.Items), err)
		}
	})
	t.Run("missing_status_and_fenced_owner_cannot_yield_partial_success", func(t *testing.T) {
		snapshot := f.fresh()
		for i, status := range snapshot.Statuses {
			if status.ID == f.b {
				snapshot.Statuses = append(snapshot.Statuses[:i], snapshot.Statuses[i+1:]...)
				break
			}
		}
		items, err := f.reads.MapMemories(ctx, snapshot, owners, filter, bounds, 7, keys)
		if fault.Code(err) != "dependency_unavailable" || len(items) != 0 {
			t.Fatal("incomplete authority became map", items, err)
		}
		route, _ := f.catalog.Owner(f.b)
		if _, err = f.admins[1].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, err := f.admins[1].Exec(context.Background(), `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, route.Bucket)
			if err != nil {
				t.Error(err)
			}
		})
		items, err = f.reads.MapMemories(ctx, f.fresh(), owners, filter, bounds, 7, keys)
		if fault.Code(err) != "dependency_unavailable" || len(items) != 0 {
			t.Fatal("fenced primary returned subset", items, err)
		}
		covers, err := f.reads.ClusterPreviews(ctx, f.fresh(), owners, token, "", 7, keys)
		if fault.Code(err) != "dependency_unavailable" || len(covers.Items) != 0 {
			t.Fatal("fenced cover subset", covers, err)
		}
	})

	t.Run("inactive_owner_is_excluded_but_invalid_input_is_rejected", func(t *testing.T) {
		snapshot := f.fresh()
		for i, status := range snapshot.Statuses {
			if status.ID == f.b {
				snapshot.Statuses[i].State = "DELETED"
				snapshot.Statuses[i].Version++
				break
			}
		}
		items, err := f.reads.MapMemories(ctx, snapshot, owners, filter, bounds, 7, keys)
		if err != nil || len(items) != 1 || items[0].Count != 23 {
			t.Fatal("deleted owner affected map", items, err)
		}
		for _, zoom := range []float64{math.NaN(), math.Inf(1)} {
			if _, err = f.reads.MapMemories(ctx, f.fresh(), owners, filter, bounds, zoom, keys); fault.Code(err) != "invalid_request" {
				t.Fatal("invalid camera accepted", err)
			}
		}
		if _, err = f.reads.MapMemories(ctx, f.fresh(), owners, filter, memory.Bounds{West: 181}, 7, keys); fault.Code(err) != "invalid_request" {
			t.Fatal("invalid viewport accepted", err)
		}
	})

	t.Run("pin_keeps_owner_and_dateline_viewport_keeps_both_sides", func(t *testing.T) {
		for i, owner := range []string{f.a, f.b} {
			lon := 179.9
			if i == 1 {
				lon = -179.9
			}
			if _, err := f.admins[i].Exec(ctx, `UPDATE app.memories SET approved_location=ST_SetSRID(ST_Point($2,0),4326) WHERE id=$1`, f.records[owner][0], lon); err != nil {
				t.Fatal(err)
			}
		}
		defer func() {
			for i, owner := range []string{f.a, f.b} {
				_, err := f.admins[i].Exec(context.Background(), `UPDATE app.memories SET approved_location=ST_SetSRID(ST_Point($2,41.31),4326) WHERE id=$1`, f.records[owner][0], 69.25+float64(i)/10000)
				if err != nil {
					t.Error(err)
				}
			}
		}()
		items, err := f.reads.MapMemories(ctx, f.fresh(), owners, filter, memory.Bounds{West: 170, South: -10, East: -170, North: 10}, 25, keys)
		if err != nil || len(items) != 2 {
			t.Fatal("dateline points lost", items, err)
		}
		for _, item := range items {
			if item.Type != "pin" || item.Count != 1 || item.ID == "" || item.OwnerID != f.a && item.OwnerID != f.b || item.Preview == nil {
				t.Fatal("pin owner or cover missing", item)
			}
		}
	})

	t.Run("more_than_200_owners_on_one_primary_are_not_a_total_limit", func(t *testing.T) {
		snapshot := f.fresh()
		extra := make([]string, 203)
		for i := range extra {
			extra[i] = readOwner(t, f.catalog, "shard-a")
			snapshot.Statuses = append(snapshot.Statuses, identity.AccountStatus{ID: extra[i], State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true})
			snapshot.Profiles = append(snapshot.Profiles, identity.ProfileCard{ID: extra[i], Handle: "map_" + extra[i][:8], DisplayName: "Additional reader", Avatar: "planet-sage", Version: 1})
		}
		statements := []string{
			`INSERT INTO app.subjects(id,state,generation,version,provisioned) SELECT unnest($1::uuid[]),'ACTIVE',1,1,true`,
			`INSERT INTO app.access_categories(id,owner_id,name,normalized_name) SELECT gen_random_uuid(),id,'Map category','map category' FROM unnest($1::uuid[]) AS id`,
			`INSERT INTO app.friendships(user_low_id,user_high_id,requested_by,state,accepted_at) SELECT least(id,$2::uuid),greatest(id,$2::uuid),$2,'ACCEPTED',now() FROM unnest($1::uuid[]) AS id`,
			`INSERT INTO app.audience_groups(id,owner_id,name,normalized_name) SELECT gen_random_uuid(),id,'Map readers','map readers' FROM unnest($1::uuid[]) AS id`,
			`INSERT INTO app.audience_group_members(owner_id,group_id,member_user_id) SELECT owner_id,id,$2 FROM app.audience_groups WHERE owner_id=ANY($1::uuid[])`,
			`INSERT INTO app.category_group_grants(owner_id,category_id,group_id) SELECT c.owner_id,c.id,g.id FROM app.access_categories c JOIN app.audience_groups g USING(owner_id) WHERE c.owner_id=ANY($1::uuid[])`,
			`INSERT INTO app.memories(id,owner_id,access_category_id,state,title,approved_location,location_source,created_by)
    SELECT gen_random_uuid(),owner_id,id,'PUBLISHED','Additional point',ST_SetSRID(ST_Point(69.25,41.31),4326),'MANUAL',owner_id FROM app.access_categories WHERE owner_id=ANY($1::uuid[])`,
		}
		for _, statement := range statements {
			args := []any{extra}
			if strings.Contains(statement, "$2") {
				args = append(args, f.actor)
			}
			if _, err := f.admins[0].Exec(ctx, statement, args...); err != nil {
				t.Fatal(err)
			}
		}
		selected := append(append([]string{}, owners...), extra...)
		snapshot.CheckedAt = time.Now()
		items, err := f.reads.MapMemories(ctx, snapshot, selected, filter, bounds, 7, keys)
		if err != nil || len(items) != 1 || items[0].Count != 249 {
			t.Fatal("SQL batch size became owner cap", items, err)
		}
	})

	t.Run("coarsening_retains_every_point_and_full_wire_budget", func(t *testing.T) {
		if _, err := f.admins[0].Exec(ctx, `INSERT INTO app.memories(id,owner_id,access_category_id,state,title,approved_location,location_source,created_by)
   SELECT gen_random_uuid(),$1,$2,'PUBLISHED',repeat('Long title ',18),ST_SetSRID(ST_Point(-170+i*0.6,-70+(i%140)),4326),'MANUAL',$1
   FROM generate_series(1,531) AS i`, f.a, f.categories[f.a]); err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		items, err := f.reads.MapMemories(ctx, f.fresh(), owners, filter, memory.Bounds{West: -180, South: -90, East: 180, North: 90}, 25, keys)
		if err != nil {
			t.Fatal(err)
		}
		count := 0
		for _, item := range items {
			count += item.Count
		}
		wire, _ := json.Marshal(items)
		if count != 577 || len(items) > 500 || len(wire)+1024 > memory.MapBodyBudgetBytes {
			t.Fatal("coarsening clipped visible points", count, len(items), len(wire))
		}
		t.Logf("Merged %d visible points into %d cells, %d wire bytes, %s", count, len(items), len(wire), time.Since(started))
	})
}

func TestMapReadsWithUnrelatedPausedPrimary(t *testing.T) {
	source := testkit.SQLShards(t, "mp_memories_map")
	_, router := memoryReadRouter(t, source, 1)
	reads, err := postgres.NewRoutedReads(router)
	if err != nil {
		t.Fatal(err)
	}
	owner := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	snapshot := access.Snapshot{Actor: owner, CheckedAt: time.Now(), Statuses: []identity.AccountStatus{{ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true}}}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	started := time.Now()
	keys := memoryReadKeys()
	items, err := reads.MapMemories(ctx, snapshot, []string{owner}, memory.Filter{Owner: "me"}, memory.Bounds{West: 69, South: 41, East: 70, North: 42}, 7, keys)
	if err != nil || len(items) != 1 || items[0].Count != 23 {
		t.Fatal("healthy B map depended on A", items, err)
	}
	page, err := reads.ExpandCluster(ctx, snapshot, []string{owner}, items[0].Token, "", 7, keys)
	if err != nil || len(page.Items) != 7 {
		t.Fatal("healthy expansion depended on A", len(page.Items), err)
	}
	covers, err := reads.ClusterPreviews(ctx, snapshot, []string{owner}, items[0].Token, "", 7, keys)
	if err != nil || len(covers.Items) != 7 {
		t.Fatal("healthy covers depended on A", len(covers.Items), err)
	}
	t.Logf("Healthy B map, expansion and covers with A physically paused: %s", time.Since(started))

	a := readOwner(t, router.Catalog(), "shard-a")
	snapshot.CheckedAt = time.Now()
	snapshot.Statuses = append(snapshot.Statuses, identity.AccountStatus{ID: a, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true})
	required, cancelRequired := context.WithTimeout(t.Context(), 700*time.Millisecond)
	defer cancelRequired()
	items, err = reads.MapMemories(required, snapshot, []string{owner, a}, memory.Filter{Owner: "all"}, memory.Bounds{West: -180, South: -90, East: 180, North: 90}, 7, keys)
	if fault.Code(err) != "dependency_unavailable" || len(items) != 0 {
		t.Fatal("required unavailable primary returned map subset", items, err)
	}
}
