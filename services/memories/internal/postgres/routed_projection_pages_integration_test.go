//go:build integration

package postgres_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/testkit"
)

func TestRoutedProjectionPages(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_projection_pages")
	prepareCommandOwners(t, f)
	ctx := t.Context()
	keys := memoryReadKeys()
	owners := []string{f.b, f.a, f.a}
	source := &socialDirectory{inner: commandAuthority(f), admins: f.admins}
	service := access.Service{Directory: source, Relations: noCommandRelations{}}
	activity, err := postgres.NewRoutedActivity(f.router, service)
	if err != nil {
		t.Fatal(err)
	}
	for index, owner := range []string{f.a, f.b} {
		tag, album := uuid.NewString(), uuid.NewString()
		if _, err = f.admins[index].Exec(ctx, `INSERT INTO app.tags(id,owner_id,name,normalized_name) VALUES($1,$2,'Visible tag','visible tag')`, tag, owner); err != nil {
			t.Fatal(err)
		}
		if _, err = f.admins[index].Exec(ctx, `INSERT INTO app.memory_tags(owner_id,memory_id,tag_id) VALUES($1,$2,$3)`, owner, f.records[owner][0], tag); err != nil {
			t.Fatal(err)
		}
		if _, err = f.admins[index].Exec(ctx, `INSERT INTO app.collections(id,owner_id,title,share_with_friends) VALUES($1,$2,'Visible album',true)`, album, owner); err != nil {
			t.Fatal(err)
		}
		if _, err = f.admins[index].Exec(ctx, `INSERT INTO app.collection_memories(owner_id,collection_id,memory_id,position) VALUES($1,$2,$3,1)`, owner, album, f.records[owner][0]); err != nil {
			t.Fatal(err)
		}
	}
	var facetCursor string
	t.Run("facets_merge_all_kinds_in_global_order", func(t *testing.T) {
		found := map[string]bool{}
		cursor, previous := "", ""
		counts := map[string]int{}
		for pages := 0; pages < 10; pages++ {
			page, err := f.reads.ListMemoryFilters(ctx, f.fresh(), owners, 2, cursor, keys)
			if err != nil {
				t.Fatal(err)
			}
			for _, item := range page.Items {
				if found[item.Key()] || item.Key() <= previous || item.ID == f.hidden || strings.Contains(item.Name, "Stale") {
					t.Fatal("wrong facet merge", item)
				}
				if item.Kind != "authors" && item.OwnerID != f.a && item.OwnerID != f.b {
					t.Fatal("unselected owner", item)
				}
				found[item.Key()] = true
				counts[item.Kind]++
				previous = item.Key()
			}
			if cursor == "" {
				facetCursor = page.NextCursor
			}
			cursor = page.NextCursor
			if cursor == "" {
				break
			}
		}
		if len(found) != 8 {
			t.Fatal("partial directory", len(found), counts)
		}
		for _, kind := range []string{"authors", "categories", "tags", "collections"} {
			if counts[kind] != 2 {
				t.Fatal(kind, counts)
			}
		}
	})
	t.Run("facet_cursor_binds_actor_selection_and_catalogue", func(t *testing.T) {
		if _, err := f.reads.ListMemoryFilters(ctx, f.fresh(), []string{f.a}, 2, facetCursor, keys); fault.Code(err) != "invalid_cursor" {
			t.Fatal(err)
		}
		other := f.fresh()
		other.Actor = f.b
		if _, err := f.reads.ListMemoryFilters(ctx, other, owners, 2, facetCursor, keys); fault.Code(err) != "invalid_cursor" {
			t.Fatal(err)
		}
		_, router := memoryReadRouter(t, f.source, 2)
		reader, _ := postgres.NewRoutedReads(router)
		if _, err := reader.ListMemoryFilters(ctx, f.fresh(), owners, 2, facetCursor, keys); fault.Code(err) != "invalid_cursor" {
			t.Fatal(err)
		}
	})
	t.Run("foreign_album_relation_fails_instead_of_disclosing_a_retained_copy", func(t *testing.T) {
		album := uuid.NewString()
		if _, err := f.admins[0].Exec(ctx, `INSERT INTO app.collections(id,owner_id,title,share_with_friends) VALUES($1,$2,'Foreign retained album',true)`, album, f.hidden); err != nil {
			t.Fatal(err)
		}
		if _, err := f.admins[0].Exec(ctx, `INSERT INTO app.collection_memories(owner_id,collection_id,memory_id,position) VALUES($1,$2,$3,1)`, f.a, album, f.records[f.a][0]); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, err := f.admins[0].Exec(context.Background(), `DELETE FROM app.collection_memories WHERE collection_id=$1`, album)
			if err != nil {
				t.Error(err)
			}
		})
		page, err := f.reads.ListMemoryFilters(ctx, f.fresh(), owners, 100, "", keys)
		if fault.Code(err) != "dependency_unavailable" || len(page.Items) != 0 {
			t.Fatal("foreign library authority trusted", page, err)
		}
	})
	t.Run("facet_pages_do_not_cap_the_owner_set_at_200", func(t *testing.T) {
		snapshot, extra := seedAdditionalReadOwners(t, f, 203)
		selected := append(slices.Clone(owners), extra...)
		seen := map[string]bool{}
		cursor := ""
		for pages := 0; pages < 12; pages++ {
			snapshot.CheckedAt = time.Now()
			page, err := f.reads.ListMemoryFilters(ctx, snapshot, selected, 100, cursor, keys)
			if err != nil {
				t.Fatal(err)
			}
			for _, row := range page.Items {
				if seen[row.Key()] {
					t.Fatal("duplicate facet", row)
				}
				seen[row.Key()] = true
			}
			cursor = page.NextCursor
			if cursor == "" {
				break
			}
		}
		if len(seen) != 414 {
			t.Fatal("SQL batch size became total facet limit", len(seen))
		}
	})

	t.Run("canceled_empty_owner_set_does_not_become_success", func(t *testing.T) {
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		page, err := f.reads.ListMemoryFilters(canceled, f.fresh(), nil, 100, "", keys)
		if fault.Code(err) != "dependency_unavailable" || len(page.Items) != 0 {
			t.Fatal("cancellation counted as empty success", page, err)
		}
	})

	t.Run("required_facet_primary_cannot_return_a_partial_directory", func(t *testing.T) {
		route, _ := f.catalog.Owner(f.b)
		if _, err := f.admins[1].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, err := f.admins[1].Exec(context.Background(), `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, route.Bucket)
			if err != nil {
				t.Error(err)
			}
		})
		page, err := f.reads.ListMemoryFilters(ctx, f.fresh(), owners, 100, "", keys)
		if fault.Code(err) != "dependency_unavailable" || len(page.Items) != 0 {
			t.Fatal("partial facets escaped", page, err)
		}
	})
	// Historical actors are public Identity facts, not owners of this memory.
	editor, deleted, far := readOwner(t, f.catalog, "shard-a"), uuid.NewString(), uuid.NewString()
	for _, id := range []string{editor, deleted, far} {
		source.inner.statuses[id] = identity.AccountStatus{ID: id, State: "ACTIVE", Generation: 1, Version: 2, AuthVersion: 1, Provisioned: true,
			Handle: "author_" + id[:8], DisplayName: "Current " + id[:8], Avatar: "planet-sage"}
		for _, db := range f.admins {
			if _, err := db.Exec(ctx, `INSERT INTO app.subjects(id,state,generation,version,provisioned,handle,display_name,avatar)
    VALUES($1,'ACTIVE',1,1,true,$2,'STALE AUTHOR','planet-sage')`, id, "old_"+id[:8]); err != nil {
				t.Fatal(err)
			}
		}
	}
	id := f.records[f.b][0]
	auditIDs := make([]string, 21)
	for i := range auditIDs {
		actor := any(editor)
		if i == 17 {
			actor = far
		}
		if i == 16 {
			actor = nil
		}
		if i == 15 {
			actor = deleted
		}
		auditIDs[i] = uuid.NewString()
		if _, err := f.admins[1].Exec(ctx, `INSERT INTO app.audit_events(id,owner_id,actor_id,action,entity_type,entity_id,entity_version,memory_id,safe_details,created_at)
   VALUES($1,$2,$3,'memory.updated','memory',$4,1,$4,'{"fields":["title"]}',$5)`, auditIDs[i], f.b, actor, id, time.Now().UTC().Add(time.Duration(i-100)*time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	var activityCursor string
	t.Run("history_refreshes_only_issued_authors_and_closes_SQL_before_RPC", func(t *testing.T) {
		source.mu.Lock()
		source.calls = nil
		source.fail = far
		source.mu.Unlock()
		defer func() { source.mu.Lock(); source.fail = ""; source.mu.Unlock() }()
		page, err := activity.ListMemoryActivity(ctx, f.actor, f.b, id, 3, "", keys)
		if err != nil || len(page.Items) != 3 || page.NextCursor == "" {
			t.Fatal(page, err)
		}
		for _, row := range page.Items {
			if row.ActorID == nil || *row.ActorID != editor || row.ActorName != source.inner.statuses[editor].DisplayName {
				t.Fatal("stale author escaped", row)
			}
		}
		source.mu.Lock()
		calls := slices.Clone(source.calls)
		source.mu.Unlock()
		for _, ids := range calls {
			if slices.Contains(ids, far) || len(ids) > 3 {
				t.Fatal("unneeded author gated first page", ids)
			}
		}
		activityCursor = page.NextCursor
		next, err := activity.ListMemoryActivity(ctx, f.actor, f.b, id, 3, page.NextCursor, keys)
		if fault.Code(err) != "dependency_unavailable" || len(next.Items) != 0 {
			t.Fatal("mandatory author failure returned partial history", next, err)
		}
	})

	t.Run("missing_required_author_status_cannot_be_a_successful_page", func(t *testing.T) {
		source.mu.Lock()
		source.omit = editor
		source.mu.Unlock()
		defer func() { source.mu.Lock(); source.omit = ""; source.mu.Unlock() }()
		page, err := activity.ListMemoryActivity(ctx, f.actor, f.b, id, 3, "", keys)
		if fault.Code(err) != "dependency_unavailable" || len(page.Items) != 0 {
			t.Fatal("missing author status hidden", page, err)
		}
	})

	t.Run("full_history_keeps_unknown_and_deleted_authors_without_stale_names", func(t *testing.T) {
		source.inner.mu.Lock()
		status := source.inner.statuses[deleted]
		status.State = "DELETED"
		status.Version++
		status.Generation++
		source.inner.statuses[deleted] = status
		source.inner.mu.Unlock()
		cursor := ""
		seen := map[string]bool{}
		unknown, redacted := false, false
		for pages := 0; pages < 12; pages++ {
			page, err := activity.ListMemoryActivity(ctx, f.actor, f.b, id, 4, cursor, keys)
			if err != nil {
				t.Fatal(err)
			}
			for _, row := range page.Items {
				if seen[row.ID] || len(row.Fields) != 1 || row.Fields[0] != "title" {
					t.Fatal("duplicate or unsafe activity", row)
				}
				seen[row.ID] = true
				if row.ActorID == nil {
					unknown = true
					if row.ActorName != "" {
						t.Fatal("unknown actor named", row)
					}
				} else if *row.ActorID == deleted {
					redacted = true
					if row.ActorName != "" {
						t.Fatal("deleted actor named", row)
					}
				}
			}
			cursor = page.NextCursor
			if cursor == "" {
				break
			}
		}
		if len(seen) != 21 || !unknown || !redacted {
			t.Fatal("partial history", len(seen), unknown, redacted)
		}
	})

	t.Run("retained_foreign_audit_row_fails_instead_of_joining_another_owner", func(t *testing.T) {
		event := uuid.NewString()
		if _, err := f.admins[1].Exec(ctx, `INSERT INTO app.audit_events(id,owner_id,action,entity_type,entity_id,entity_version,memory_id)
   VALUES($1,$2,'memory.updated','memory',$3,1,$3)`, event, f.hidden, id); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, err := f.admins[1].Exec(context.Background(), `DELETE FROM app.audit_events WHERE id=$1`, event)
			if err != nil {
				t.Error(err)
			}
		})
		page, err := activity.ListMemoryActivity(ctx, f.actor, f.b, id, 3, "", keys)
		if fault.Code(err) != "dependency_unavailable" || len(page.Items) != 0 {
			t.Fatal("foreign audit owner ignored", page, err)
		}
	})

	t.Run("history_cursor_binds_owner_memory_actor_catalogue_and_operation", func(t *testing.T) {
		for _, target := range []struct{ actor, owner, id, cursor string }{{f.actor, f.a, id, activityCursor}, {f.actor, f.b, f.records[f.b][1], activityCursor}, {f.b, f.b, id, activityCursor}, {f.actor, f.b, id, facetCursor}} {
			if _, err := activity.ListMemoryActivity(ctx, target.actor, target.owner, target.id, 3, target.cursor, keys); fault.Code(err) != "invalid_cursor" {
				t.Fatal("history cursor substituted", target, err)
			}
		}
		_, router := memoryReadRouter(t, f.source, 2)
		other, _ := postgres.NewRoutedActivity(router, service)
		if _, err := other.ListMemoryActivity(ctx, f.actor, f.b, id, 3, activityCursor, keys); fault.Code(err) != "invalid_cursor" {
			t.Fatal("catalogue cursor substituted", err)
		}
		if _, err := activity.ListMemoryActivity(ctx, f.actor, f.a, id, 3, "", keys); fault.Code(err) != "resource_not_found" {
			t.Fatal("wrong owner scanned another primary", err)
		}
	})
	t.Run("author_rewrite_in_the_RPC_gap_restarts_the_same_page", func(t *testing.T) {
		changed := false
		source.hook = func(probe context.Context, ids []string) error {
			if !changed && slices.Contains(ids, editor) {
				changed = true
				_, err := f.admins[1].Exec(probe, `UPDATE app.audit_events SET actor_id=$2 WHERE id=$1`, auditIDs[20], far)
				return err
			}
			return nil
		}
		defer func() { source.hook = nil }()
		page, err := activity.ListMemoryActivity(ctx, f.actor, f.b, id, 3, "", keys)
		if err != nil || !changed || len(page.Items) != 3 || page.Items[0].ActorID == nil || *page.Items[0].ActorID != far || page.Items[0].ActorName != source.inner.statuses[far].DisplayName {
			t.Fatal("mixed candidate identity escaped", page, err)
		}
	})
	t.Run("revocation_in_the_RPC_gap_returns_no_old_history", func(t *testing.T) {
		changed := false
		source.hook = func(probe context.Context, ids []string) error {
			if !changed && slices.Contains(ids, editor) {
				changed = true
				if _, err := f.admins[1].Exec(probe, `DELETE FROM app.friendships WHERE user_low_id=least($1::uuid,$2::uuid) AND user_high_id=greatest($1::uuid,$2::uuid)`, f.actor, f.b); err != nil {
					return err
				}
				_, err := f.admins[1].Exec(probe, `UPDATE app.owner_revisions SET spatial_revision=spatial_revision+1 WHERE owner_id=$1`, f.b)
				return err
			}
			return nil
		}
		t.Cleanup(func() {
			source.hook = nil
			_, err := f.admins[1].Exec(context.Background(), `INSERT INTO app.friendships(user_low_id,user_high_id,requested_by,state,accepted_at)
   VALUES(least($1::uuid,$2::uuid),greatest($1::uuid,$2::uuid),$1,'ACCEPTED',now())`, f.actor, f.b)
			if err != nil {
				t.Error(err)
			}
		})
		page, err := activity.ListMemoryActivity(ctx, f.actor, f.b, id, 3, "", keys)
		if !changed || fault.Code(err) != "resource_not_found" || len(page.Items) != 0 {
			t.Fatal("old authorized history escaped", page, err)
		}
		facets, err := f.reads.ListMemoryFilters(ctx, f.fresh(), owners, 100, facetCursor, keys)
		if err != nil || len(facets.Items) != 3 {
			t.Fatal("old facet cursor did not recheck current rights", facets, err)
		}
		for _, facet := range facets.Items {
			if facet.OwnerID != f.a {
				t.Fatal("revoked owner in continued directory", facet)
			}
		}

	})
	t.Run("continuous_revisions_respect_deadline_and_author_memories_fence_is_irrelevant", func(t *testing.T) {
		route, _ := f.catalog.Owner(editor)
		if _, err := f.admins[0].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, err := f.admins[0].Exec(context.Background(), `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, route.Bucket)
			if err != nil {
				t.Error(err)
			}
		})
		page, err := activity.ListMemoryActivity(ctx, f.actor, f.b, id, 3, "", keys)
		if err != nil || len(page.Items) != 3 {
			t.Fatal("author's Memories primary gated public Identity name", page, err)
		}
		source.hook = func(probe context.Context, ids []string) error {
			if slices.Contains(ids, editor) {
				_, err := f.admins[1].Exec(probe, `UPDATE app.owner_revisions SET spatial_revision=spatial_revision+1 WHERE owner_id=$1`, f.b)
				return err
			}
			return nil
		}
		defer func() { source.hook = nil }()
		deadline, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
		defer cancel()
		page, err = activity.ListMemoryActivity(deadline, f.actor, f.b, id, 3, "", keys)
		if fault.Code(err) != "dependency_unavailable" || len(page.Items) != 0 {
			t.Fatal("unstable revision returned success", page, err)
		}
	})
	// Paused-primary phase reads this technical fixture only from the healthy DB.
	if _, err := f.admins[1].Exec(ctx, `CREATE TABLE app.projection_page_fixture(memory_id uuid NOT NULL,editor_id uuid NOT NULL,far_id uuid NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.admins[1].Exec(ctx, `INSERT INTO app.projection_page_fixture VALUES($1,$2,$3)`, id, editor, far); err != nil {
		t.Fatal(err)
	}
}

func TestProjectionPagesWithUnrelatedPausedPrimary(t *testing.T) {
	source := testkit.SQLShards(t, "mp_memories_projection_pages")
	_, router := memoryReadRouter(t, source, 1)
	reads, _ := postgres.NewRoutedReads(router)
	owner := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	snapshot := access.Snapshot{Actor: owner, CheckedAt: time.Now(), Statuses: []identity.AccountStatus{{ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true}}, Profiles: []identity.ProfileCard{{ID: owner, Handle: "read_" + owner[:8], DisplayName: "Current owner", Avatar: "planet-sage", Version: 1}}}
	db, err := pgx.Connect(t.Context(), source.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	var memoryID, editor, far string
	if err = db.QueryRow(t.Context(), `SELECT memory_id::text,editor_id::text,far_id::text FROM app.projection_page_fixture`).Scan(&memoryID, &editor, &far); err != nil {
		t.Fatal(err)
	}
	inner := &commandDirectory{statuses: map[string]identity.AccountStatus{}}
	for _, id := range []string{owner, editor, far} {
		inner.statuses[id] = identity.AccountStatus{ID: id, State: "ACTIVE", Generation: 1, Version: 2, AuthVersion: 1, Provisioned: true, Handle: "current_" + id[:8], DisplayName: "Current " + id[:8], Avatar: "planet-sage"}
	}
	directory := &socialDirectory{inner: inner, admins: []*pgx.Conn{db}}
	activity, err := postgres.NewRoutedActivity(router, access.Service{Directory: directory})
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	facets, err := reads.ListMemoryFilters(t.Context(), snapshot, []string{owner}, 100, "", memoryReadKeys())
	if err != nil || len(facets.Items) != 4 {
		t.Fatal("healthy facets depend on A", facets, err)
	}
	page, err := activity.ListMemoryActivity(t.Context(), owner, owner, memoryID, 3, "", memoryReadKeys())
	if err != nil || len(page.Items) != 3 {
		t.Fatal("healthy activity depends on A", page, err)
	}
	t.Logf("Healthy B facets and activity, including A-owned author facts, with A physically paused: %s", time.Since(started))
}
