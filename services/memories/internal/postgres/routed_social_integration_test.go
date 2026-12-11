//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/testkit"
)

type socialDirectory struct {
	inner  *commandDirectory
	admins []*pgx.Conn
	mu     sync.Mutex
	calls  [][]string
	fail   string
	omit   string
	hook   func(context.Context, []string) error
}

func (d *socialDirectory) Statuses(ctx context.Context, ids []string) (identity.StatusBatch, error) {
	d.mu.Lock()
	d.calls = append(d.calls, slices.Clone(ids))
	fail, omit, hook := d.fail, d.omit, d.hook
	d.mu.Unlock()
	if len(ids) > 200 {
		return identity.StatusBatch{}, fault.New("invalid_request")
	}
	if err := ctx.Err(); err != nil {
		return identity.StatusBatch{}, err
	}
	probe, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	for _, db := range d.admins {
		var open int
		var activity string
		if err := db.QueryRow(probe, `SELECT count(*),coalesce(jsonb_agg(jsonb_build_object(
            'state',state,'wait_type',wait_event_type,'wait_event',wait_event,
            'operation',split_part(query,' ',1),'blocking',cardinality(pg_blocking_pids(pid)))), '[]')::text
            FROM pg_stat_activity WHERE datname=current_database() AND usename='mp_memories_runtime'
                AND xact_start IS NOT NULL`).Scan(&open, &activity); err != nil {
			return identity.StatusBatch{}, err
		}
		if open != 0 {
			return identity.StatusBatch{}, fmt.Errorf("Identity RPC entered with %d open SQL roots: %s", open, activity)
		}
	}
	if hook != nil {
		if err := hook(probe, ids); err != nil {
			return identity.StatusBatch{}, err
		}
	}
	if slices.Contains(ids, fail) {
		return identity.StatusBatch{}, fault.New("dependency_unavailable")
	}
	out, err := d.inner.Statuses(ctx, ids)
	if omit != "" {
		out.Items = slices.DeleteFunc(out.Items, func(s identity.AccountStatus) bool { return s.ID == omit })
	}
	return out, err
}
func socialField(t *testing.T, row json.RawMessage, key string) string {
	t.Helper()
	var item map[string]json.RawMessage
	var value string
	if err := json.Unmarshal(row, &item); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(item[key], &value); err != nil {
		t.Fatal(err)
	}
	return value
}

func TestRoutedSocialReads(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_social")
	prepareCommandOwners(t, f)
	_, router := memoryReadRouterWithLimit(t, f.source, 1, 1)
	directory := &socialDirectory{inner: commandAuthority(f), admins: f.admins}
	source := access.Service{Directory: directory, Relations: noCommandRelations{}}
	reads, err := postgres.NewRoutedSocial(router, source)
	if err != nil {
		t.Fatal(err)
	}
	commands, err := postgres.NewRoutedCommands(router, source, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	relations, err := postgres.NewRoutedRelations(router, source, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	group := uuid.NewString()
	for _, db := range f.admins {
		if _, err := db.Exec(ctx, `INSERT INTO app.audience_groups(id,owner_id,name,normalized_name) VALUES($1,$2,'Directory','directory')`, group, f.actor); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.admins[0].Exec(ctx, `INSERT INTO app.category_group_grants(owner_id,category_id,group_id) VALUES($1,$2,$3)`, f.actor, f.categories[f.actor], group); err != nil {
		t.Fatal(err)
	}
	activePeers := []string{f.a, f.b, f.hidden}
	deadPeers := []string{}
	for i := range 64 {
		peer := uuid.NewString()
		status := identity.AccountStatus{ID: peer, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true, Handle: "person_" + peer[:8], DisplayName: "Fresh " + peer[:8], Avatar: "planet-sage"}
		relation := fmt.Sprintf("80000000-0000-4000-8000-%012x", 100+i)
		if i < 9 {
			status.State, status.Generation, status.Version = "DELETED", 2, 2
			relation = fmt.Sprintf("00000000-0000-4000-8000-%012x", 100+i)
			deadPeers = append(deadPeers, peer)
		} else {
			activePeers = append(activePeers, peer)
		}
		directory.inner.statuses[peer] = status
		for index, db := range f.admins {
			if _, err := db.Exec(ctx, `INSERT INTO app.subjects(id,state,generation,version,provisioned,handle,display_name,avatar) VALUES($1,'ACTIVE',1,1,true,$2,'STALE NAME','planet-sage')`, peer, "old_"+peer[:8]); err != nil {
				t.Fatal(err)
			}
			route, _ := f.catalog.Owner(peer)
			if route.ShardID == f.source.Nodes[index].ID {
				if _, err := db.Exec(ctx, `INSERT INTO app.owner_revisions(owner_id) VALUES($1)`, peer); err != nil {
					t.Fatal(err)
				}
			}
		}
		if _, err := f.admins[0].Exec(ctx, `INSERT INTO app.friendships(id,user_low_id,user_high_id,requested_by,state,accepted_at) VALUES($1,least($2::uuid,$3::uuid),greatest($2::uuid,$3::uuid),$2,'ACCEPTED',now())`, relation, f.actor, peer); err != nil {
			t.Fatal(err)
		}
	}
	allPeers := append(slices.Clone(activePeers), deadPeers...)
	for i, peer := range []string{f.a, f.b, f.hidden} {
		if _, err := f.admins[0].Exec(ctx, `UPDATE app.friendships SET id=$3 WHERE user_low_id=least($1::uuid,$2::uuid) AND user_high_id=greatest($1::uuid,$2::uuid)`, f.actor, peer, fmt.Sprintf("80000000-0000-4000-8000-%012x", i+1)); err != nil {
			t.Fatal(err)
		}
	}
	for _, peer := range allPeers {
		if _, err := f.admins[0].Exec(ctx, `INSERT INTO app.audience_group_members(owner_id,group_id,member_user_id) VALUES($1,$2,$3)`, f.actor, group, peer); err != nil {
			t.Fatal(err)
		}
	}
	var peerByKey []struct{ key, peer string }
	rows, err := f.admins[0].Query(ctx, `SELECT id::text,CASE WHEN user_low_id=$1 THEN user_high_id ELSE user_low_id END::text FROM app.friendships WHERE $1 IN(user_low_id,user_high_id) ORDER BY id`, f.actor)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var item struct{ key, peer string }
		if err := rows.Scan(&item.key, &item.peer); err != nil {
			t.Fatal(err)
		}
		peerByKey = append(peerByKey, item)
	}
	rows.Close()
	if len(peerByKey) < 25 {
		t.Fatal("fixture too small")
	}
	t.Run("page fills past deleted candidates and never uses another primary", func(t *testing.T) {
		cursor := ""
		seen := map[string]bool{}
		for pages := 0; pages < 30; pages++ {
			page, err := reads.ListSocial(ctx, f.actor, "friends", "", 7, cursor, memoryReadKeys())
			if err != nil {
				t.Fatal(err)
			}
			for _, row := range page.Items {
				peer := socialField(t, row, "user_id")
				if !slices.Contains(activePeers, peer) || seen[peer] || strings.Contains(string(row), "STALE NAME") {
					t.Fatal("inactive, stale or duplicate profile", string(row))
				}
				seen[peer] = true
			}
			cursor = page.NextCursor
			if cursor == "" {
				break
			}
		}
		if len(seen) != len(activePeers) {
			t.Fatal("page truncation", len(seen), len(activePeers))
		}
		directory.mu.Lock()
		defer directory.mu.Unlock()
		for _, ids := range directory.calls {
			if len(ids) > 9 {
				t.Fatal("Identity request exceeded this page's candidates", len(ids))
			}
		}
	})
	t.Run("unrelated Identity failure is skipped but mandatory failure discards partial rows", func(t *testing.T) {
		directory.fail = peerByKey[len(peerByKey)-1].peer
		if page, err := reads.ListSocial(ctx, f.actor, "friends", "", 7, "", memoryReadKeys()); err != nil || len(page.Items) != 7 {
			t.Fatal("unrelated user gated first page", page, err)
		}
		directory.fail = peerByKey[16].peer
		if page, err := reads.ListSocial(ctx, f.actor, "friends", "", 7, "", memoryReadKeys()); fault.Code(err) != "dependency_unavailable" || len(page.Items) != 0 || page.NextCursor != "" {
			t.Fatal("mandatory RPC failure became a partial/empty success", page, err)
		}
		directory.fail = ""
		directory.omit = peerByKey[16].peer
		if _, err := reads.ListSocial(ctx, f.actor, "friends", "", 7, "", memoryReadKeys()); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("missing Identity fact accepted", err)
		}
		directory.omit = ""
	})
	t.Run("cursor binds route, group, actor and catalogue", func(t *testing.T) {
		page, err := reads.ListSocial(ctx, f.actor, "friends", "", 7, "", memoryReadKeys())
		if err != nil || page.NextCursor == "" {
			t.Fatal(err)
		}
		if _, err := reads.ListSocial(ctx, f.actor, "blocks", "", 7, page.NextCursor, memoryReadKeys()); fault.Code(err) != "invalid_cursor" {
			t.Fatal("cursor crossed route", err)
		}
		if _, err := reads.ListSocial(ctx, f.b, "friends", "", 7, page.NextCursor, memoryReadKeys()); fault.Code(err) != "invalid_cursor" {
			t.Fatal("cursor crossed actor", err)
		}
		_, newRouter := memoryReadRouterWithLimit(t, f.source, 2, 1)
		changed, _ := postgres.NewRoutedSocial(newRouter, source)
		if _, err := changed.ListSocial(ctx, f.actor, "friends", "", 7, page.NextCursor, memoryReadKeys()); fault.Code(err) != "invalid_cursor" {
			t.Fatal("cursor crossed catalogue", err)
		}
		members, err := reads.ListGroupMembers(ctx, f.actor, group, 7, "", memoryReadKeys())
		if err != nil || members.NextCursor == "" {
			t.Fatal(err)
		}
		if _, err := reads.ListGroupMembers(ctx, f.actor, uuid.NewString(), 7, members.NextCursor, memoryReadKeys()); fault.Code(err) != "invalid_cursor" {
			t.Fatal("cursor crossed group", err)
		}
	})
	t.Run("category and memory previews match effective access", func(t *testing.T) {
		category, err := reads.PreviewAudience(ctx, f.actor, f.categories[f.actor], "", nil, 100, "", memoryReadKeys())
		if err != nil || len(category.Items) != len(activePeers) {
			t.Fatal("category preview", len(category.Items), err)
		}
		empty, err := reads.PreviewAudience(ctx, f.actor, f.categories[f.actor], "", []string{}, 100, "", memoryReadKeys())
		if err != nil || len(empty.Items) != 0 {
			t.Fatal("empty grants became defaults", empty, err)
		}
		actual, err := reads.PreviewAudience(ctx, f.actor, "", f.records[f.actor][0], nil, 100, "", memoryReadKeys())
		if err != nil || len(actual.Items) != len(activePeers) {
			t.Fatal("memory preview", len(actual.Items), err)
		}
		if _, err := reads.PreviewAudience(ctx, f.actor, f.categories[f.b], "", nil, 100, "", memoryReadKeys()); fault.Code(err) != "resource_not_found" {
			t.Fatal("foreign category disclosed audience", err)
		}
		if _, err := reads.FriendPreview(ctx, f.actor, f.records[f.b][0], f.b); fault.Code(err) != "resource_not_found" {
			t.Fatal("viewer preview could inspect a foreign memory", err)
		}
		preview, err := reads.FriendPreview(ctx, f.actor, f.records[f.actor][0], f.b)
		if err != nil || preview["allowed"] != true || preview["preview_only"] != true {
			t.Fatal(preview, err)
		}
		profile, err := reads.ProfileByID(ctx, f.actor, f.b)
		if err != nil || socialField(t, profile, "relationship_status") != "ACCEPTED" {
			t.Fatal(string(profile), err)
		}
	})

	t.Run("request direction and resource detail use the actor index", func(t *testing.T) {
		peer := readOwner(t, f.catalog, "shard-b")
		status := identity.AccountStatus{ID: peer, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true, Handle: "pending_person", DisplayName: "Pending person", Avatar: "planet-sage"}
		directory.inner.statuses[peer] = status
		for _, db := range f.admins {
			if _, err := db.Exec(ctx, `INSERT INTO app.subjects(id,state,generation,version,provisioned) VALUES($1,'ACTIVE',1,1,true)`, peer); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := f.admins[1].Exec(ctx, `INSERT INTO app.owner_revisions(owner_id) VALUES($1)`, peer); err != nil {
			t.Fatal(err)
		}
		command := ownerMutation(f.actor, "POST /api/v1/friend-requests")
		created, err := relations.FriendRequest(ctx, f.fresh(), command, peer)
		if err != nil {
			t.Fatal(err)
		}
		outgoing, err := reads.ListSocial(ctx, f.actor, "requests", "outgoing", 10, "", memoryReadKeys())
		if err != nil || len(outgoing.Items) != 1 || socialField(t, outgoing.Items[0], "id") != created.ID {
			t.Fatal(outgoing, err)
		}
		incoming, err := reads.ListSocial(ctx, peer, "requests", "", 10, "", memoryReadKeys())
		if err != nil || len(incoming.Items) != 1 || socialField(t, incoming.Items[0], "user_id") != f.actor {
			t.Fatal(incoming, err)
		}
		none, err := reads.ListSocial(ctx, f.actor, "requests", "incoming", 10, "", memoryReadKeys())
		if err != nil || len(none.Items) != 0 {
			t.Fatal(none, err)
		}
		detail, err := reads.Friendship(ctx, peer, created.ID)
		if err != nil || socialField(t, detail, "state") != "PENDING" {
			t.Fatal(string(detail), err)
		}
		profile, err := reads.ProfileByID(ctx, f.actor, peer)
		if err != nil || socialField(t, profile, "relationship_status") != "PENDING_OUTGOING" {
			t.Fatal(string(profile), err)
		}
		cancel := ownerMutation(f.actor, "DELETE /api/v1/friend-requests/"+created.ID)
		if _, err := relations.RequestAction(ctx, f.fresh(), cancel, created.ID, 1, false); err != nil {
			t.Fatal(err)
		}
		if _, err := reads.Friendship(ctx, peer, created.ID); fault.Code(err) != "resource_not_found" {
			t.Fatal("deleted request detail remained visible", err)
		}
	})
	t.Run("peer Memories fence does not gate fresh public Identity profile", func(t *testing.T) {
		route, _ := f.catalog.Owner(f.b)
		if _, err := f.admins[1].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		defer f.admins[1].Exec(context.Background(), `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, route.Bucket)
		if _, err := reads.ProfileByID(ctx, f.actor, f.b); err != nil {
			t.Fatal("unrelated Memories primary was consulted", err)
		}
		directory.inner.mu.Lock()
		status := directory.inner.statuses[f.b]
		status.Blocked = true
		directory.inner.statuses[f.b] = status
		directory.inner.mu.Unlock()
		if _, err := reads.ProfileByID(ctx, f.actor, f.b); err != nil {
			t.Fatal("peer login restriction was confused with sharing revocation", err)
		}
		directory.inner.mu.Lock()
		status.Blocked = false
		directory.inner.statuses[f.b] = status
		directory.inner.mu.Unlock()
	})
	t.Run("inconsistent foreign album edge is not trusted as audience authority", func(t *testing.T) {
		album := uuid.NewString()
		memoryID := f.records[f.actor][0]
		if _, err := f.admins[0].Exec(ctx, `INSERT INTO app.collections(id,owner_id,title,share_with_friends) VALUES($1,$2,'Foreign retained album',true)`, album, f.b); err != nil {
			t.Fatal(err)
		}
		defer f.admins[0].Exec(context.Background(), `DELETE FROM app.collections WHERE id=$1`, album)
		if _, err := f.admins[0].Exec(ctx, `INSERT INTO app.collection_memories(owner_id,collection_id,memory_id,position) VALUES($1,$2,$3,0)`, f.actor, album, memoryID); err != nil {
			t.Fatal(err)
		}
		if page, err := reads.PreviewAudience(ctx, f.actor, "", memoryID, nil, 10, "", memoryReadKeys()); fault.Code(err) != "dependency_unavailable" || len(page.Items) != 0 {
			t.Fatal("foreign ownership became a partial audience", page, err)
		}
		if _, err := reads.FriendPreview(ctx, f.actor, memoryID, f.b); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("foreign album supplied preview rights", err)
		}
	})
	t.Run("group membership command survives result loss and keeps one privacy operation", func(t *testing.T) {
		c := ownerMutation(f.actor, "POST /api/v1/audience-groups")
		created, err := commands.CreateLibrary(ctx, f.fresh(), f.actor, c, library.Group, library.Input{Name: "Controlled"})
		if err != nil {
			t.Fatal(err)
		}
		add := ownerMutation(f.actor, "PUT /api/v1/audience-groups/"+created.ID+"/members/"+f.b)
		out, err := commands.SetMembership(ctx, f.fresh(), f.actor, add, created.ID, f.b, 1, true)
		if err != nil || out.Status != 200 {
			t.Fatal(out, err)
		}
		again, err := commands.SetMembership(ctx, f.fresh(), f.actor, add, created.ID, f.b, 1, true)
		if err != nil || !again.Replayed {
			t.Fatal(again, err)
		}
		members, err := reads.ListGroupMembers(ctx, f.actor, created.ID, 10, "", memoryReadKeys())
		if err != nil || len(members.Items) != 1 || socialField(t, members.Items[0], "user_id") != f.b {
			t.Fatal(members, err)
		}
		remove := ownerMutation(f.actor, "DELETE /api/v1/audience-groups/"+created.ID+"/members/"+f.b)
		rejectOwnerAck(t, f.admins[0], true)
		if _, err := commands.SetMembership(ctx, f.fresh(), f.actor, remove, created.ID, f.b, 2, false); fault.Code(err) != "dependency_unavailable" {
			t.Fatal(err)
		}
		rejectOwnerAck(t, f.admins[0], false)
		restarted, err := postgres.NewRoutedCommands(router, source, memoryReadKeys())
		if err != nil {
			t.Fatal(err)
		}
		out, err = restarted.SetMembership(ctx, f.fresh(), f.actor, remove, created.ID, f.b, 2, false)
		if err != nil || out.Status != 202 || out.OperationID == "" || !out.Replayed {
			t.Fatal(out, err)
		}
		again, err = restarted.SetMembership(ctx, f.fresh(), f.actor, remove, created.ID, f.b, 2, false)
		if err != nil || again.OperationID != out.OperationID {
			t.Fatal("privacy operation changed", again, err)
		}
		var version int64
		if err := f.admins[0].QueryRow(ctx, `SELECT version FROM app.audience_groups WHERE id=$1`, created.ID).Scan(&version); err != nil || version != 3 {
			t.Fatal("membership replayed its effect", version, err)
		}

		var revision int64
		if err := f.admins[0].QueryRow(ctx, `SELECT spatial_revision FROM app.owner_revisions WHERE owner_id=$1`, f.actor).Scan(&revision); err != nil {
			t.Fatal(err)
		}
		if _, err := f.admins[0].Exec(ctx, `DELETE FROM app.owner_revisions WHERE owner_id=$1`, f.actor); err != nil {
			t.Fatal(err)
		}
		retry := ownerMutation(f.actor, add.Scope)
		_, failedErr := commands.SetMembership(ctx, f.fresh(), f.actor, retry, created.ID, f.b, 3, true)
		if _, err := f.admins[0].Exec(ctx, `INSERT INTO app.owner_revisions(owner_id,spatial_revision) VALUES($1,$2)`, f.actor, revision); err != nil {
			t.Fatal(err)
		}
		if fault.Code(failedErr) != "dependency_unavailable" {
			t.Fatal("missing technical metadata became a permanent client error", failedErr)
		}
		restored, err := commands.SetMembership(ctx, f.fresh(), f.actor, retry, created.ID, f.b, 3, true)
		if err != nil || restored.Status != 200 {
			t.Fatal("same-key retry after metadata repair failed", restored, err)
		}
		if _, err := commands.SetMembership(ctx, f.fresh(), f.b, ownerMutation(f.actor, add.Scope), created.ID, f.b, 3, true); fault.Code(err) != "operation_not_allowed" {
			t.Fatal("foreign owner edited group", err)
		}
	})
	t.Run("revision change restarts page instead of mixing permissions", func(t *testing.T) {
		removed := ""
		done := false
		directory.hook = func(ctx context.Context, ids []string) error {
			if done || len(ids) < 2 {
				return nil
			}
			done = true
			for _, id := range ids {
				if id != f.actor && !slices.Contains(deadPeers, id) {
					removed = id
					break
				}
			}
			if removed == "" {
				return nil
			}
			if _, err := f.admins[0].Exec(ctx, `DELETE FROM app.audience_group_members WHERE owner_id=$1 AND group_id=$2 AND member_user_id=$3`, f.actor, group, removed); err != nil {
				return err
			}
			_, err := f.admins[0].Exec(ctx, `UPDATE app.owner_revisions SET spatial_revision=spatial_revision+1 WHERE owner_id=$1`, f.actor)
			return err
		}
		page, err := reads.ListGroupMembers(ctx, f.actor, group, 20, "", memoryReadKeys())
		directory.hook = nil
		if err != nil || removed == "" {
			t.Fatal("revision hook", removed, err)
		}
		for _, row := range page.Items {
			if socialField(t, row, "user_id") == removed {
				t.Fatal("revoked membership escaped")
			}
		}
	})
	t.Run("block immediately removes a profile and friendship from subsequent reads", func(t *testing.T) {
		peer := f.hidden
		block := ownerMutation(f.actor, "PUT /api/v1/me/blocks/"+peer)
		if _, err := relations.RestrictPerson(ctx, f.fresh(), block, peer, "block"); err != nil {
			t.Fatal(err)
		}
		if _, err := reads.ProfileByID(ctx, f.actor, peer); fault.Code(err) != "resource_not_found" {
			t.Fatal("blocked profile remained visible", err)
		}
		blocks, err := reads.ListSocial(ctx, f.actor, "blocks", "", 10, "", memoryReadKeys())
		if err != nil || len(blocks.Items) != 1 || socialField(t, blocks.Items[0], "user_id") != peer {
			t.Fatal(blocks, err)
		}
		directory.inner.mu.Lock()
		status := directory.inner.statuses[peer]
		status.State, status.Generation, status.Version = "DELETED", 2, 2
		directory.inner.statuses[peer] = status
		directory.inner.mu.Unlock()
		masked, err := reads.ListSocial(ctx, f.actor, "blocks", "", 10, "", memoryReadKeys())
		if err != nil || socialField(t, masked.Items[0], "display_name") != "Deleted account" {
			t.Fatal("deleted name not masked", masked, err)
		}
	})

	t.Run("continuous revision changes respect the request deadline", func(t *testing.T) {
		directory.hook = func(probe context.Context, ids []string) error {
			if len(ids) < 2 {
				return nil
			}
			_, err := f.admins[0].Exec(probe, `UPDATE app.owner_revisions SET spatial_revision=spatial_revision+1 WHERE owner_id=$1`, f.actor)
			return err
		}
		defer func() { directory.hook = nil }()
		t.Cleanup(func() { waitRoutedCancellation(t, router, f.admins) })
		for range 3 {
			short, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
			started := time.Now()
			page, err := reads.ListGroupMembers(short, f.actor, group, 20, "", memoryReadKeys())
			cancel()
			if fault.Code(err) != "dependency_unavailable" || len(page.Items) != 0 || time.Since(started) > 500*time.Millisecond {
				t.Fatal("unstable page exceeded deadline or escaped", page, err)
			}
			waitRoutedCancellation(t, router, f.admins)
		}
	})
	t.Run("mandatory owner fence and cancellation cannot produce partial success", func(t *testing.T) {
		route, _ := f.catalog.Owner(f.actor)
		if _, err := f.admins[0].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		if _, err := reads.ListSocial(ctx, f.actor, "friends", "", 10, "", memoryReadKeys()); fault.Code(err) != "dependency_unavailable" {
			t.Fatal(err)
		}
		if _, err := f.admins[0].Exec(ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		canceled, stop := context.WithCancel(ctx)
		stop()
		if _, err := reads.ListSocial(canceled, f.actor, "friends", "", 10, "", memoryReadKeys()); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("canceled read succeeded", err)
		}
	})
	if _, err := f.admins[1].Exec(ctx, `CREATE TABLE app.social_fixture(actor uuid PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.admins[1].Exec(ctx, `INSERT INTO app.social_fixture VALUES($1)`, f.actor); err != nil {
		t.Fatal(err)
	}
}

func TestSocialReadsWithUnrelatedPausedPrimary(t *testing.T) {
	f := testkit.SQLShards(t, "mp_memories_social")
	_, router := memoryReadRouterWithLimit(t, f, 1, 1)
	db, err := pgx.Connect(t.Context(), f.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	actor := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	var peer, group, memoryID string
	if err := db.QueryRow(t.Context(), `SELECT actor::text FROM app.social_fixture`).Scan(&peer); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(t.Context(), `SELECT id::text FROM app.audience_groups WHERE owner_id=$1 AND normalized_name='readers'`, actor).Scan(&group); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(t.Context(), `SELECT id::text FROM app.memories WHERE owner_id=$1 LIMIT 1`, actor).Scan(&memoryID); err != nil {
		t.Fatal(err)
	}
	directory := &socialDirectory{inner: &commandDirectory{statuses: map[string]identity.AccountStatus{}}, admins: []*pgx.Conn{db}}
	for _, id := range []string{actor, peer} {
		directory.inner.statuses[id] = identity.AccountStatus{ID: id, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true, Handle: "read_" + id[:8], DisplayName: "Owner " + id[:8], Avatar: "planet-sage"}
	}
	reads, err := postgres.NewRoutedSocial(router, access.Service{Directory: directory})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	started := time.Now()
	page, err := reads.ListSocial(ctx, actor, "friends", "", 10, "", memoryReadKeys())
	if err != nil || len(page.Items) != 1 || socialField(t, page.Items[0], "user_id") != peer {
		t.Fatal(page, err)
	}
	members, err := reads.ListGroupMembers(ctx, actor, group, 10, "", memoryReadKeys())
	if err != nil || len(members.Items) != 1 {
		t.Fatal(members, err)
	}
	preview, err := reads.FriendPreview(ctx, actor, memoryID, peer)
	if err != nil || preview["allowed"] != true {
		t.Fatal(preview, err)
	}
	if _, err := reads.ProfileByID(ctx, actor, peer); err != nil {
		t.Fatal(err)
	}
	t.Logf("Healthy B friend, member, profile and access preview with A physically paused: %s", time.Since(started))
}
