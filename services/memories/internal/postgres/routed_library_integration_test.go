//go:build integration

package postgres_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/testkit"
)

func TestRoutedLibraryReads(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_library_reads")
	prepareCommandOwners(t, f)
	ctx := t.Context()
	expected := []string{}
	all := map[string][]string{}
	for _, owner := range []string{f.actor, f.a, f.b, f.hidden} {
		route, _ := f.catalog.Owner(owner)
		node := 0
		if route.ShardID == "shard-b" {
			node = 1
		}
		for index := range 17 {
			id := uuid.NewString()
			all[owner] = append(all[owner], id)
			if _, err := f.admins[node].Exec(ctx, `INSERT INTO app.collections(id,owner_id,title,share_with_friends,collaborative,created_at)
                VALUES($1,$2,$3,true,true,$4)`, id, owner, fmt.Sprintf("Album %s %02d", owner[:8], index), time.Now().Add(-time.Hour)); err != nil {
				t.Fatal(err)
			}
			if owner != f.hidden {
				expected = append(expected, id)
			}
		}
	}
	private := uuid.NewString()
	if _, err := f.admins[1].Exec(ctx, `INSERT INTO app.collections(id,owner_id,title) VALUES($1,$2,'Private hidden album')`, private, f.b); err != nil {
		t.Fatal(err)
	}
	explicit := uuid.NewString()
	if _, err := f.admins[1].Exec(ctx, `INSERT INTO app.collections(id,owner_id,title) VALUES($1,$2,'Explicit editors')`, explicit, f.b); err != nil {
		t.Fatal(err)
	}
	if _, err := f.admins[1].Exec(ctx, `INSERT INTO app.collection_members(collection_id,user_id,role) VALUES($1,$2,'editor')`, explicit, f.actor); err != nil {
		t.Fatal(err)
	}
	expected = append(expected, explicit)
	if _, err := f.admins[1].Exec(ctx, `INSERT INTO app.collection_memories(owner_id,collection_id,memory_id,position)
        VALUES($1,$2,$3,1)`, f.b, all[f.b][0], f.records[f.b][0]); err != nil {
		t.Fatal(err)
	}
	if _, err := f.admins[0].Exec(ctx, `INSERT INTO app.collections(id,owner_id,title,share_with_friends,created_at)
        VALUES($1,$2,'Stale misplaced album',true,$3)`, all[f.b][0], f.b, time.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	slices.Sort(expected)
	owners := []string{f.actor, f.a, f.b}
	t.Run("explicit_owner_lookup_and_current_permissions", func(t *testing.T) {
		nodes, err := f.reads.Library(ctx, f.fresh(), f.b, library.Collection, all[f.b][0])
		if err != nil || len(nodes) != 1 || nodes[0].Title == "Stale misplaced album" || nodes[0].OwnerID != f.b || !nodes[0].CanEdit || nodes[0].Count != 1 {
			t.Fatal("foreign copy, wrong owner or wrong count", nodes, err)
		}
		if _, err := f.reads.Library(ctx, f.fresh(), f.a, library.Collection, all[f.b][0]); fault.Code(err) != "resource_not_found" {
			t.Fatal("wrong-owner lookup widened the primary", err)
		}
		if _, err := f.reads.Library(ctx, f.fresh(), f.b, library.Collection, private); fault.Code(err) != "resource_not_found" {
			t.Fatal("private album visible", err)
		}
		nodes, err = f.reads.Library(ctx, f.fresh(), f.b, library.Collection, explicit)
		if err != nil || len(nodes) != 1 || !nodes[0].CanEdit || len(nodes[0].Members) != 0 {
			t.Fatal("explicit editor or hidden member list", nodes, err)
		}
		if _, err := f.reads.Library(ctx, f.fresh(), f.b, library.Category, f.categories[f.b]); fault.Code(err) != "resource_not_found" {
			t.Fatal("a friend's classifications were exposed", err)
		}
	})
	t.Run("globally_ordered_pages_with_complete_owner_scope_and_cutoff", func(t *testing.T) {
		cursor := ""
		seen := []string{}
		for pageNumber := 0; ; pageNumber++ {
			page, err := f.reads.ListLibrary(ctx, f.fresh(), owners, library.Collection, true, 7, cursor, memoryReadKeys())
			if err != nil || len(page.Items) > 7 {
				t.Fatal(page, err)
			}
			for _, node := range page.Items {
				if node.Title == "Stale misplaced album" || node.OwnerID == f.hidden {
					t.Fatal("a co-located unrequested owner or stale copy escaped", node)
				}
				seen = append(seen, node.ID)
			}
			if pageNumber == 0 {
				if _, err := f.admins[1].Exec(ctx, `INSERT INTO app.collections(owner_id,title,share_with_friends,created_at)
                    VALUES($1,'Created after the first page',true,$2)`, f.b, time.Now().Add(time.Second)); err != nil {
					t.Fatal(err)
				}
			}
			if page.NextCursor == "" {
				break
			}
			cursor = page.NextCursor
			if pageNumber > len(expected) {
				t.Fatal("cursor stopped advancing")
			}
		}
		if !slices.Equal(seen, expected) {
			t.Fatal("global paging lost, duplicated or reordered albums", seen, expected)
		}
	})
	t.Run("owned_pages_and_cursor_context_are_bound", func(t *testing.T) {
		page, err := f.reads.ListLibrary(ctx, f.fresh(), []string{f.actor}, library.Collection, false, 3, "", memoryReadKeys())
		if err != nil || len(page.Items) != 3 || page.NextCursor == "" {
			t.Fatal(page, err)
		}
		if _, err := f.reads.ListLibrary(ctx, f.fresh(), owners, library.Collection, true, 3, page.NextCursor, memoryReadKeys()); fault.Code(err) != "invalid_cursor" {
			t.Fatal("owned cursor reused for shared data", err)
		}
		page, err = f.reads.ListLibrary(ctx, f.fresh(), owners, library.Collection, true, 3, "", memoryReadKeys())
		if err != nil {
			t.Fatal(err)
		}
		for _, selected := range [][]string{{f.actor, f.b}, {f.actor, f.a, f.b, f.hidden}} {
			if _, err := f.reads.ListLibrary(ctx, f.fresh(), selected, library.Collection, true, 3, page.NextCursor, memoryReadKeys()); fault.Code(err) != "invalid_cursor" {
				t.Fatal("cursor changed its owner selection", err)
			}
		}
		if _, err := f.reads.ListLibrary(ctx, actorSnapshot(f, f.a), owners, library.Collection, true, 3, page.NextCursor, memoryReadKeys()); fault.Code(err) != "invalid_cursor" {
			t.Fatal("cursor changed its viewer", err)
		}
		_, router := memoryReadRouter(t, f.source, 2)
		changed, _ := postgres.NewRoutedReads(router)
		if _, err := changed.ListLibrary(ctx, f.fresh(), owners, library.Collection, true, 3, page.NextCursor, memoryReadKeys()); fault.Code(err) != "invalid_cursor" {
			t.Fatal("cursor crossed a catalogue revision", err)
		}
		next, err := f.reads.ListLibrary(ctx, f.fresh(), []string{f.b, f.actor, f.a, f.b}, library.Collection, true, 3, page.NextCursor, memoryReadKeys())
		if err != nil || len(next.Items) == 0 {
			t.Fatal("canonical owner ordering changed a valid cursor", next, err)
		}
	})
	t.Run("revocation_missing_facts_and_fenced_primary_do_not_return_partial_pages", func(t *testing.T) {
		if _, err := f.admins[1].Exec(ctx, `DELETE FROM app.collection_members WHERE collection_id=$1`, explicit); err != nil {
			t.Fatal(err)
		}
		if _, err := f.reads.Library(ctx, f.fresh(), f.b, library.Collection, explicit); fault.Code(err) != "resource_not_found" {
			t.Fatal("revoked editor could read the album", err)
		}
		snapshot := f.fresh()
		snapshot.Statuses = slices.DeleteFunc(snapshot.Statuses, func(status identity.AccountStatus) bool { return status.ID == f.b })
		page, err := f.reads.ListLibrary(ctx, snapshot, owners, library.Collection, true, 7, "", memoryReadKeys())
		if fault.Code(err) != "dependency_unavailable" || len(page.Items) != 0 {
			t.Fatal("missing facts became a partial page", page, err)
		}
		route, _ := f.catalog.Owner(f.b)
		if _, err := f.admins[1].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		page, err = f.reads.ListLibrary(ctx, f.fresh(), owners, library.Collection, true, 7, "", memoryReadKeys())
		if _, restoreErr := f.admins[1].Exec(ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, route.Bucket); restoreErr != nil {
			t.Fatal(restoreErr)
		}
		if fault.Code(err) != "dependency_unavailable" || len(page.Items) != 0 {
			t.Fatal("fenced primary became a partial page", page, err)
		}
	})
	t.Run("more_than_one_owner_batch_is_complete", func(t *testing.T) {
		snapshot := f.fresh()
		selected := []string{f.actor}
		for range 231 {
			id, album := readOwner(t, f.catalog, "shard-a"), uuid.NewString()
			selected = append(selected, id)
			snapshot.Statuses = append(snapshot.Statuses, identity.AccountStatus{ID: id, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true})
			snapshot.Profiles = append(snapshot.Profiles, identity.ProfileCard{ID: id, Handle: "owner_" + id[:8], DisplayName: "Owner", Avatar: "planet-sage", Version: 1})
			if _, err := f.admins[0].Exec(ctx, `WITH owner AS (
                INSERT INTO app.subjects(id,state,generation,version,provisioned) VALUES($1,'ACTIVE',1,1,true) RETURNING id
            ), friend AS (
                INSERT INTO app.friendships(user_low_id,user_high_id,requested_by,state,accepted_at)
                SELECT least(id,$2::uuid),greatest(id,$2::uuid),$2,'ACCEPTED',now() FROM owner RETURNING id
            ) INSERT INTO app.collections(id,owner_id,title,share_with_friends) VALUES($3,$1,'Batch album',true)`, id, f.actor, album); err != nil {
				t.Fatal(err)
			}
		}
		snapshot.CheckedAt = time.Now()
		cursor, count := "", 0
		for {
			page, err := f.reads.ListLibrary(ctx, snapshot, selected, library.Collection, true, 100, cursor, memoryReadKeys())
			if err != nil {
				t.Fatal(err)
			}
			count += len(page.Items)
			if page.NextCursor == "" {
				break
			}
			cursor = page.NextCursor
			snapshot.CheckedAt = time.Now()
		}
		if count != 231+len(all[f.actor]) {
			t.Fatal("owner batches were truncated", count)
		}
	})
	t.Run("local_page_wrapper_keeps_current_representation", func(t *testing.T) {
		store := &postgres.Store{Pool: f.admins[1], Epoch: f.source.Epoch}
		if err := store.WithRequest(ctx, actorSnapshot(f, f.b), func(scoped *postgres.Store) error {
			page, err := scoped.ListLibrary(ctx, f.b, library.Category, false, 100, "", memoryReadKeys())
			if err != nil || len(page.Items) != 2 || page.Items[0].OwnerID != f.b || page.NextCursor != "" {
				t.Fatal(page, err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
	t.Log("Real two-primary library reads kept exact owners, current ACL/counts, globally ordered bounded pages and scope-bound cursors")
}

func TestLibraryReadsWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_memories_library_reads")
	_, router := memoryReadRouterWithLimit(t, fixture, 1, 1)
	reads, err := postgres.NewRoutedReads(router)
	if err != nil {
		t.Fatal(err)
	}
	owner := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	snapshot := access.Snapshot{Actor: owner, CheckedAt: time.Now(),
		Statuses: []identity.AccountStatus{{ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true}},
		Profiles: []identity.ProfileCard{{ID: owner, Handle: "read_" + owner[:8], DisplayName: "Healthy B", Avatar: "planet-sage", Version: 1}},
	}
	started := time.Now()
	page, err := reads.ListLibrary(t.Context(), snapshot, []string{owner}, library.Collection, false, 7, "", memoryReadKeys())
	if err != nil || len(page.Items) != 7 {
		t.Fatal("healthy owner depended on a foreign primary", page, err)
	}
	for _, node := range page.Items {
		if node.OwnerID != owner || strings.Contains(node.Title, "misplaced") {
			t.Fatal(node)
		}
	}
	t.Logf("Healthy B album page completed in %s with A physically paused", time.Since(started))
}
