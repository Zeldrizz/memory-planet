//go:build integration

package postgres_test

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/testkit"
)

type libraryDirectory struct {
	inner *commandDirectory
	mu    sync.Mutex
	sizes []int
}

func (d *libraryDirectory) Statuses(ctx context.Context, ids []string) (identity.StatusBatch, error) {
	d.mu.Lock()
	d.sizes = append(d.sizes, len(ids))
	d.mu.Unlock()
	if len(ids) > 200 {
		return identity.StatusBatch{}, fault.New("invalid_request")
	}
	return d.inner.Statuses(ctx, ids)
}

func TestRoutedLibraryCommands(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_library")
	prepareCommandOwners(t, f)
	directory := &libraryDirectory{inner: commandAuthority(f)}
	newCommands := func(t *testing.T) *postgres.RoutedCommands {
		t.Helper()
		out, err := postgres.NewRoutedCommands(f.router, access.Service{Directory: directory, Relations: noCommandRelations{}}, memoryReadKeys())
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	commands := newCommands(t)
	ctx := t.Context()
	t.Run("all_library_kinds_keep_create_update_and_deleted_replays", func(t *testing.T) {
		for _, test := range []struct {
			kind library.Kind
			path string
		}{{library.Tag, "/api/v1/tags"}, {library.Category, "/api/v1/access-categories"}, {library.Group, "/api/v1/audience-groups"}, {library.Collection, "/api/v1/collections"}} {
			t.Run(string(test.kind), func(t *testing.T) {
				in := library.Input{Name: "Original " + string(test.kind), Title: "Original album"}
				c := ownerMutation(f.actor, "POST "+test.path)
				out, err := commands.CreateLibrary(ctx, f.fresh(), f.actor, c, test.kind, in)
				if err != nil || out.Status != 201 {
					t.Fatal(out, err)
				}
				replay, err := commands.CreateLibrary(ctx, f.fresh(), f.actor, c, test.kind, in)
				if err != nil || replay.ID != out.ID || replay.Status != 201 || !replay.Replayed {
					t.Fatal("creation receipt changed", replay, err)
				}
				in.Name, in.Title = "Updated "+string(test.kind), "Updated album"
				update := ownerMutation(f.actor, "PATCH "+test.path+"/"+out.ID)
				changed, err := commands.UpdateLibrary(ctx, f.fresh(), f.actor, update, out.ID, 1, test.kind, in)
				if err != nil || changed.Status != 200 {
					t.Fatal(changed, err)
				}
				replay, err = commands.UpdateLibrary(ctx, f.fresh(), f.actor, update, out.ID, 1, test.kind, in)
				if err != nil || replay.Status != 200 || !replay.Replayed {
					t.Fatal("update replay changed version", replay, err)
				}
				method := "DELETE " + test.path + "/" + out.ID
				if test.kind == library.Category {
					method = "POST " + test.path + "/" + out.ID + "/deletion"
				}
				remove := ownerMutation(f.actor, method)
				deleted, err := commands.DeleteLibrary(ctx, f.fresh(), f.actor, remove, out.ID, 2, test.kind, "")
				want := 202
				if test.kind == library.Tag {
					want = 204
				}
				if err != nil || deleted.Status != want || (want == 202 && deleted.OperationID == "") {
					t.Fatal("deleted row cannot be reread for owner validation", deleted, err)
				}
				replay, err = commands.DeleteLibrary(ctx, f.fresh(), f.actor, remove, out.ID, 2, test.kind, "")
				if err != nil || replay.Status != want || replay.ID != deleted.ID || replay.OperationID != deleted.OperationID || !replay.Replayed {
					t.Fatal("deleted resource lost its receipt", replay, err)
				}
			})
		}
	})
	t.Run("stable_category_and_version_failures_and_grants", func(t *testing.T) {
		category := f.categories[f.actor]
		c := ownerMutation(f.actor, "POST /api/v1/access-categories/"+category+"/deletion")
		for range 2 {
			if _, err := commands.DeleteLibrary(ctx, f.fresh(), f.actor, c, category, 1, library.Category, ""); fault.Code(err) != "category_not_empty" {
				t.Fatal("nonempty category should have a stable rejection", err)
			}
		}
		var state string
		if err := f.admins[0].QueryRow(ctx, `SELECT state FROM app.owner_commands WHERE id=$1`, ownerWorkflowID(t, f.admins[0], c)).Scan(&state); err != nil || state != "FAILED" {
			t.Fatal("business rejection retried forever", state, err)
		}
		group, err := commands.CreateLibrary(ctx, f.fresh(), f.actor, ownerMutation(f.actor, "POST /api/v1/audience-groups"), library.Group, library.Input{Name: "New readers"})
		if err != nil {
			t.Fatal(err)
		}
		grant := ownerMutation(f.actor, "PUT /api/v1/access-categories/"+category+"/grants")
		out, err := commands.ReplaceGrants(ctx, f.fresh(), f.actor, grant, category, 1, []string{group.ID})
		if err != nil || out.Status != 202 || out.OperationID == "" {
			t.Fatal(out, err)
		}
		replay, err := commands.ReplaceGrants(ctx, f.fresh(), f.actor, grant, category, 1, []string{group.ID})
		if err != nil || replay.OperationID != out.OperationID || !replay.Replayed {
			t.Fatal("grant replay created another privacy operation", replay, err)
		}
		var foreignGroup string
		if err = f.admins[0].QueryRow(ctx, `SELECT id::text FROM app.audience_groups WHERE owner_id=$1 LIMIT 1`, f.b).Scan(&foreignGroup); err != nil {
			t.Fatal(err)
		}
		foreign := ownerMutation(f.actor, "PUT /api/v1/access-categories/"+category+"/grants")
		for range 2 {
			if _, err = commands.ReplaceGrants(ctx, f.fresh(), f.actor, foreign, category, 2, []string{foreignGroup}); fault.Code(err) != "resource_not_found" {
				t.Fatal("foreign grant group accepted", err)
			}
		}
		var unchanged bool
		if err = f.admins[0].QueryRow(ctx, `SELECT version=2 AND EXISTS(
            SELECT 1 FROM app.category_group_grants WHERE category_id=$1 AND group_id=$2
        ) FROM app.access_categories WHERE id=$1`, category, group.ID).Scan(&unchanged); err != nil || !unchanged {
			t.Fatal("rejected grant partially revoked previous access", unchanged, err)
		}
		destination, err := commands.CreateLibrary(ctx, f.fresh(), f.actor, ownerMutation(f.actor, "POST /api/v1/access-categories"), library.Category, library.Input{Name: "Moved memories"})
		if err != nil {
			t.Fatal(err)
		}
		move := ownerMutation(f.actor, "POST /api/v1/access-categories/"+category+"/deletion")
		moved, err := commands.DeleteLibrary(ctx, f.fresh(), f.actor, move, category, 2, library.Category, destination.ID)
		if err != nil || moved.Status != 202 {
			t.Fatal(moved, err)
		}
		if err = f.admins[0].QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM app.access_categories WHERE id=$1)
            AND (SELECT count(*) FROM app.memories WHERE owner_id=$2 AND access_category_id=$3)=23`, category, f.actor, destination.ID).Scan(&unchanged); err != nil || !unchanged {
			t.Fatal("category deletion did not move its memories atomically", unchanged, err)
		}
		badVersion := ownerMutation(f.actor, "PATCH /api/v1/audience-groups/"+group.ID)
		for range 2 {
			if _, err = commands.UpdateLibrary(ctx, f.fresh(), f.actor, badVersion, group.ID, 99, library.Group, library.Input{Name: "Stale edit"}); fault.Code(err) != "version_conflict" {
				t.Fatal("stale update changed outcome", err)
			}
		}
	})
	t.Run("collaboration_does_not_transfer_album_administration", func(t *testing.T) {
		input := library.Input{Title: "Owner B album", Members: []library.Member{{UserID: f.actor, Role: "editor"}}}
		create := func(title string) memory.Mutation {
			in := input
			in.Title = title
			out, err := commands.CreateLibrary(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "POST /api/v1/collections"), library.Collection, in)
			if err != nil {
				t.Fatal(err)
			}
			return out
		}
		first, second := create("First shared album"), create("Second shared album")
		for _, attempt := range []func() error{
			func() error {
				_, err := commands.UpdateLibrary(ctx, f.fresh(), f.b, ownerMutation(f.actor, "PATCH /api/v1/collections/"+first.ID), first.ID, 1, library.Collection, input)
				return err
			},
			func() error {
				_, err := commands.DeleteLibrary(ctx, f.fresh(), f.b, ownerMutation(f.actor, "DELETE /api/v1/collections/"+first.ID), first.ID, 1, library.Collection, "")
				return err
			},
			func() error {
				_, err := commands.CreateLibrary(ctx, f.fresh(), f.b, ownerMutation(f.actor, "POST /api/v1/tags"), library.Tag, library.Input{Name: "Foreign tag"})
				return err
			},
		} {
			if err := attempt(); fault.Code(err) != "operation_not_allowed" {
				t.Fatal("editor changed its storage owner's library", err)
			}
		}
		in := createInput("Shared record for membership")
		in.CollectionIDs = []string{first.ID}
		record, err := commands.CreateMemory(ctx, f.fresh(), f.b, ownerMutation(f.actor, "POST /api/v1/memories"), in)
		if err != nil {
			t.Fatal(err)
		}
		link := ownerMutation(f.actor, "PUT /api/v1/collections/"+second.ID+"/memories/"+record.ID)
		rejectOwnerAck(t, f.admins[0], true)
		if _, err = commands.SetCollectionMemory(ctx, f.fresh(), f.b, link, second.ID, record.ID, 1, true); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("lost source acknowledgement was not surfaced", err)
		}
		rejectOwnerAck(t, f.admins[0], false)
		id := ownerWorkflowID(t, f.admins[0], link)
		// The target effect already committed. Later revocation cannot erase its receipt.
		if _, err = f.admins[1].Exec(ctx, `DELETE FROM app.collection_members WHERE collection_id=$1 AND user_id=$2`, second.ID, f.actor); err != nil {
			t.Fatal(err)
		}
		if err = newCommands(t).Execute(ctx, f.actor, id); err != nil {
			t.Fatal("restarted coordinator required an obsolete permission", err)
		}
		replay, err := commands.SetCollectionMemory(ctx, f.fresh(), f.b, link, second.ID, record.ID, 1, true)
		if err != nil || replay.Status != 202 || replay.OperationID == "" || !replay.Replayed {
			t.Fatal("confirmed cross-primary effect was not stable", replay, err)
		}
		var once bool
		if err = f.admins[1].QueryRow(ctx, `SELECT version=2 AND (SELECT count(*) FROM app.collection_memories WHERE collection_id=$1 AND memory_id=$2)=1
            FROM app.collections WHERE id=$1`, second.ID, record.ID).Scan(&once); err != nil || !once {
			t.Fatal("duplicate cross-primary membership", once, err)
		}
		remove := ownerMutation(f.b, "DELETE /api/v1/collections/"+second.ID+"/memories/"+record.ID)
		removed, err := commands.SetCollectionMemory(ctx, actorSnapshot(f, f.b), f.b, remove, second.ID, record.ID, 2, false)
		if err != nil || removed.Status != 202 || removed.OperationID == "" {
			t.Fatal(removed, err)
		}
		repeated, err := commands.SetCollectionMemory(ctx, actorSnapshot(f, f.b), f.b, remove, second.ID, record.ID, 2, false)
		if err != nil || !repeated.Replayed || repeated.OperationID != removed.OperationID {
			t.Fatal("membership removal lost its result", repeated, err)
		}
		if err = f.admins[1].QueryRow(ctx, `SELECT version=3 AND NOT EXISTS(
            SELECT 1 FROM app.collection_memories WHERE collection_id=$1 AND memory_id=$2
        ) FROM app.collections WHERE id=$1`, second.ID, record.ID).Scan(&once); err != nil || !once {
			t.Fatal("membership removal did not advance exactly once", once, err)
		}
		// Creating the record advanced the first album to version 2.
		// Omitted member list preserves access; an explicit empty list revokes it.
		kept, err := commands.UpdateLibrary(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "PATCH /api/v1/collections/"+first.ID), first.ID, 2, library.Collection, library.Input{Title: "Renamed shared album"})
		if err != nil || kept.Status != 200 {
			t.Fatal(kept, err)
		}
		var members int
		if err = f.admins[1].QueryRow(ctx, `SELECT count(*) FROM app.collection_members WHERE collection_id=$1`, first.ID).Scan(&members); err != nil || members != 1 {
			t.Fatal("omitted members revoked access", members, err)
		}
		clear := ownerMutation(f.b, "PATCH /api/v1/collections/"+first.ID)
		cleared, err := commands.UpdateLibrary(ctx, actorSnapshot(f, f.b), f.b, clear, first.ID, 3, library.Collection, library.Input{Title: "Private album", Members: []library.Member{}})
		if err != nil || cleared.Status != 202 {
			t.Fatal(cleared, err)
		}
		if err = f.admins[1].QueryRow(ctx, `SELECT count(*) FROM app.collection_members WHERE collection_id=$1`, first.ID).Scan(&members); err != nil || members != 0 {
			t.Fatal("empty members did not revoke access", members, err)
		}
	})
	t.Run("target_failure_rolls_back_creation", func(t *testing.T) {
		c := ownerMutation(f.actor, "POST /api/v1/tags")
		in := library.Input{Name: "Recovered tag after target failure"}
		rejectOwnerReceipt(t, f.admins[0], true)
		if _, err := commands.CreateLibrary(ctx, f.fresh(), f.actor, c, library.Tag, in); fault.Code(err) != "dependency_unavailable" {
			t.Fatal(err)
		}
		rejectOwnerReceipt(t, f.admins[0], false)
		var count int
		if err := f.admins[0].QueryRow(ctx, `SELECT count(*) FROM app.tags WHERE owner_id=$1 AND name=$2`, f.actor, in.Name).Scan(&count); err != nil || count != 0 {
			t.Fatal("target effect survived failed receipt commit", count, err)
		}
		if err := newCommands(t).Execute(ctx, f.actor, ownerWorkflowID(t, f.admins[0], c)); err != nil {
			t.Fatal(err)
		}
		out, err := commands.CreateLibrary(ctx, f.fresh(), f.actor, c, library.Tag, in)
		if err != nil || out.Status != 201 || !out.Replayed {
			t.Fatal(out, err)
		}
	})
	t.Run("member_revocation_before_recovery_rejects_unapplied_access", func(t *testing.T) {
		c := ownerMutation(f.actor, "POST /api/v1/collections")
		in := library.Input{Title: "Never grant a deleted friend", Members: []library.Member{{UserID: f.hidden, Role: "editor"}}}
		rejectOwnerReceipt(t, f.admins[0], true)
		if _, err := commands.CreateLibrary(ctx, f.fresh(), f.actor, c, library.Collection, in); fault.Code(err) != "dependency_unavailable" {
			t.Fatal(err)
		}
		rejectOwnerReceipt(t, f.admins[0], false)
		directory.inner.mu.Lock()
		status := directory.inner.statuses[f.hidden]
		status.State, status.Version = "DELETED", 2
		directory.inner.statuses[f.hidden] = status
		directory.inner.mu.Unlock()
		id := ownerWorkflowID(t, f.admins[0], c)
		if err := newCommands(t).Execute(ctx, f.actor, id); err != nil {
			t.Fatal(err)
		}
		var denied bool
		if err := f.admins[0].QueryRow(ctx, `SELECT state='FAILED' AND outcome->>'code'='validation_failed'
            AND payload_encrypted IS NULL AND NOT EXISTS(SELECT 1 FROM app.collections WHERE title=$2)
            FROM app.owner_commands WHERE id=$1`, id, in.Title).Scan(&denied); err != nil || !denied {
			t.Fatal("delayed grant ignored fresh participant status", denied, err)
		}
	})
	t.Run("missing_or_wrong_owner_keeps_negative_receipt", func(t *testing.T) {
		id := uuid.NewString()
		c := ownerMutation(f.actor, "PATCH /api/v1/tags/"+id)
		input := library.Input{Name: "Must never change a later resource"}
		if _, err := commands.UpdateLibrary(ctx, f.fresh(), f.actor, c, id, 1, library.Tag, input); fault.Code(err) != "resource_not_found" {
			t.Fatal(err)
		}
		if _, err := f.admins[0].Exec(ctx, `INSERT INTO app.tags(id,owner_id,name,normalized_name) VALUES($1,$2,'Created later','created later')`, id, f.actor); err != nil {
			t.Fatal(err)
		}
		if _, err := commands.UpdateLibrary(ctx, f.fresh(), f.actor, c, id, 1, library.Tag, input); fault.Code(err) != "resource_not_found" {
			t.Fatal("later resource bypassed retained negative receipt", err)
		}
		if _, err := commands.UpdateLibrary(ctx, actorSnapshot(f, f.a), f.a, ownerMutation(f.a, "PATCH /api/v1/tags/"+id), id, 1, library.Tag, input); fault.Code(err) != "resource_not_found" {
			t.Fatal("co-located foreign row accepted", err)
		}
	})
	t.Run("complete_member_set_survives_restart_in_bounded_rpcs", func(t *testing.T) {
		members := make([]library.Member, 251)
		snapshot := actorSnapshot(f, f.b)
		for i := range members {
			id := uuid.NewString()
			members[i] = library.Member{UserID: id}
			status := identity.AccountStatus{ID: id, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true, Handle: "member_" + id[:8], DisplayName: "Member", Avatar: "planet-sage"}
			directory.inner.statuses[id] = status
			snapshot.Statuses = append(snapshot.Statuses, status)
			snapshot.Profiles = append(snapshot.Profiles, identity.ProfileCard{ID: id, Handle: status.Handle, DisplayName: status.DisplayName, Avatar: status.Avatar, Version: 1})
			if _, err := f.admins[1].Exec(ctx, `WITH member AS (
                INSERT INTO app.subjects(id,state,generation,version,provisioned) VALUES($1,'ACTIVE',1,1,true) RETURNING id
            ) INSERT INTO app.friendships(user_low_id,user_high_id,requested_by,state,accepted_at)
                SELECT least(member.id,$2::uuid),greatest(member.id,$2::uuid),$2,'ACCEPTED',now() FROM member`, id, f.b); err != nil {
				t.Fatal(err)
			}
		}
		in := library.Input{Title: "All 251 members", Members: members}
		c := ownerMutation(f.b, "POST /api/v1/collections")
		incomplete := snapshot
		incomplete.Statuses = slices.Clone(snapshot.Statuses[:len(snapshot.Statuses)-1])
		if _, err := commands.CreateLibrary(ctx, incomplete, f.b, c, library.Collection, in); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("incomplete authority accepted", err)
		}
		rejectOwnerReceipt(t, f.admins[1], true)
		if _, err := commands.CreateLibrary(ctx, snapshot, f.b, c, library.Collection, in); fault.Code(err) != "dependency_unavailable" {
			t.Fatal(err)
		}
		rejectOwnerReceipt(t, f.admins[1], false)
		if members[0].Role != "" {
			t.Fatal("command validation mutated input")
		}
		directory.mu.Lock()
		directory.sizes = nil
		directory.mu.Unlock()
		if err := newCommands(t).Execute(ctx, f.b, ownerWorkflowID(t, f.admins[1], c)); err != nil {
			t.Fatal(err)
		}
		directory.mu.Lock()
		if !slices.Equal(directory.sizes, []int{200, 52}) {
			t.Error("participants dropped or fetched without bounds", directory.sizes)
		}
		directory.mu.Unlock()
		var count int
		if err := f.admins[1].QueryRow(ctx, `SELECT count(*) FROM app.collection_members member JOIN app.collections album ON album.id=member.collection_id
            WHERE album.owner_id=$1 AND album.title=$2 AND member.role='viewer'`, f.b, in.Title).Scan(&count); err != nil || count != 251 {
			t.Fatal("member set was truncated after recovery", count, err)
		}
	})
	// The physical-failure phase starts the actual component worker without a client retry.
	rejectOwnerReceipt(t, f.admins[1], true)
	if _, err := commands.CreateLibrary(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "POST /api/v1/tags"), library.Tag, library.Input{Name: "Recovered library with A down"}); fault.Code(err) != "dependency_unavailable" {
		t.Fatal(err)
	}
	rejectOwnerReceipt(t, f.admins[1], false)
	t.Log("Real two-primary library commands preserved ownership, deleted-resource replay, grants, collaboration, full member batches and lost-ACK recovery")
}

func TestLibraryCommandsWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_memories_library")
	_, router := memoryReadRouter(t, fixture, 1)
	owner := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	directory := &commandDirectory{statuses: map[string]identity.AccountStatus{owner: {ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true, Handle: "read_" + owner[:8], DisplayName: "Healthy B", Avatar: "planet-sage"}}}
	commands, err := postgres.NewRoutedCommands(router, access.Service{Directory: directory, Relations: noCommandRelations{}}, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	db, err := pgx.Connect(t.Context(), fixture.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	ctx, cancel := context.WithTimeout(t.Context(), 22*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- commands.Run(ctx, slog.New(slog.NewTextHandler(io.Discard, nil))) }()
	started := time.Now()
	for {
		var succeeded bool
		if err = db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.owner_commands c
            JOIN app.tags tag ON tag.id=(c.outcome->'result'->>'id')::uuid
            WHERE c.actor_id=$1 AND c.state='SUCCEEDED' AND c.payload_encrypted IS NULL
                AND tag.name='Recovered library with A down'
                AND EXISTS(SELECT 1 FROM app.audit_events a WHERE a.entity_id=tag.id AND a.correlation_id=c.correlation_id))`, owner).Scan(&succeeded); err != nil {
			t.Fatal(err)
		}
		if succeeded {
			break
		}
		select {
		case err := <-done:
			t.Fatal("recovery worker stopped", err)
		default:
		}
		if ctx.Err() != nil {
			t.Fatal("healthy library queue depended on A", ctx.Err())
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	t.Logf("Durable B-owned library command recovered in %s with A physically paused", time.Since(started))
}
