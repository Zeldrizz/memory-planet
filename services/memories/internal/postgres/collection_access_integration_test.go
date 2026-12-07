//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
)

func TestAlbumAudienceControlsReadsFiltersAndMediaPreviews(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner, viewer, other := seed(t, store, dir), seed(t, store, dir), seed(t, store, dir)
	if _, err := store.Pool.Exec(ctx, `INSERT INTO app.friendships(user_low_id,user_high_id,requested_by,state,accepted_at)
        VALUES(least($1::uuid,$2::uuid),greatest($1::uuid,$2::uuid),$1,'ACCEPTED',now())`, owner, viewer); err != nil {
		t.Fatal(err)
	}
	var albumID, privateAlbum, memoryID string
	if err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		result, err := repo.CreateLibrary(ctx, command(owner, "POST /api/v1/collections"), library.Collection, library.Input{Title: "Shared album", ShareWithFriends: true})
		if err != nil {
			return err
		}
		albumID = result.ID
		result, err = repo.CreateLibrary(ctx, command(owner, "POST /api/v1/collections"), library.Collection, library.Input{Title: "Private album"})
		if err != nil {
			return err
		}
		privateAlbum = result.ID
		result, err = repo.CreateMemory(ctx, command(owner, "POST /api/v1/memories"), memory.Input{Title: "Album memory", CollectionIDs: []string{albumID, privateAlbum}, Location: &memory.Location{Lon: 10, Lat: 20, Source: "MANUAL"}})
		memoryID = result.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Pool.Exec(ctx, `UPDATE app.memories SET state='PUBLISHED' WHERE id=$1`, memoryID); err != nil {
		t.Fatal(err)
	}
	video, photo, poster, thumbnail := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	for index, a := range []struct{ id, kind, variant, role string }{{video, "VIDEO", poster, "POSTER"}, {photo, "IMAGE", thumbnail, "THUMBNAIL"}} {
		descriptor, _ := json.Marshal(map[string]any{"variants": []map[string]any{{"id": a.variant, "role": a.role}}})
		if _, err := store.Pool.Exec(ctx, `INSERT INTO app.attachment_slots(id,owner_id,memory_id,state,kind,display_name,position,memory_generation,owner_generation,descriptor)
            VALUES($1,$2,$3,'READY',$4,'Synthetic file',$5,1,1,$6)`, a.id, owner, memoryID, a.kind, index, descriptor); err != nil {
			t.Fatal(err)
		}
	}
	if err := scoped(t, store, dir, viewer, func(repo *postgres.Store) error {
		record, err := repo.Memory(ctx, viewer, memoryID)
		if err != nil {
			return err
		}
		if len(record.CollectionIDs) != 1 || record.CollectionIDs[0] != albumID {
			t.Fatal("private album membership leaked", record.CollectionIDs)
		}
		bounds := memory.Bounds{West: -180, East: 180, South: -90, North: 90}
		pins, err := repo.MapMemories(ctx, viewer, memory.Filter{Owner: "friends", CollectionID: albumID}, bounds, 12, keyring())
		if err != nil {
			return err
		}
		if len(pins) != 1 || pins[0].Preview == nil || pins[0].Preview.AssetID != photo || pins[0].Preview.VariantID != thumbnail {
			t.Fatal("photo was not preferred to video", pins)
		}
		page, err := repo.ListMemories(ctx, viewer, memory.Filter{Owner: "friends", CollectionID: privateAlbum}, 20, "", keyring())
		if err != nil {
			return err
		}
		if len(page.Items) != 0 {
			t.Fatal("private album could be probed through filters")
		}
		facets, err := repo.MemoryFilters(ctx, viewer, paging.Query{Limit: 100, Cutoff: time.Now().Add(time.Second)})
		if err != nil {
			return err
		}
		for _, facet := range facets {
			if facet.ID == privateAlbum {
				t.Fatal("private album name leaked")
			}
		}
		audience, err := repo.AudiencePreview(ctx, owner, "", memoryID, nil, paging.Query{Limit: 100, Cutoff: time.Now().Add(time.Second)})
		if err != nil {
			return err
		}
		if len(audience) != 1 {
			t.Fatal("audience preview disagrees with reads", len(audience))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	denied := func(actor string) {
		t.Helper()
		err := scoped(t, store, dir, actor, func(repo *postgres.Store) error { _, err := repo.Memory(ctx, actor, memoryID); return err })
		if fault.Code(err) != "resource_not_found" {
			t.Fatal("expected concealed memory", actor, err)
		}
	}
	denied(other)
	if _, err := store.Pool.Exec(ctx, `UPDATE app.memories SET state='DRAFT' WHERE id=$1`, memoryID); err != nil {
		t.Fatal(err)
	}
	denied(viewer)
	if _, err := store.Pool.Exec(ctx, `UPDATE app.memories SET state='PUBLISHED' WHERE id=$1`, memoryID); err != nil {
		t.Fatal(err)
	}
	if err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		nodes, err := repo.Library(ctx, owner, library.Collection, albumID)
		if err != nil {
			return err
		}
		result, err := repo.UpdateLibrary(ctx, command(owner, "PATCH /api/v1/collections/"+albumID), albumID, nodes[0].Version, library.Collection, library.Input{Title: "Shared album"}, keyring())
		if err == nil && (result.OperationID == "" || result.Status != 202) {
			t.Fatal("audience revocation lacks durable privacy intent")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	denied(viewer)
	if err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		record, err := repo.Memory(ctx, owner, memoryID)
		if err != nil {
			return err
		}
		ids := []string{}
		_, err = repo.PatchMemory(ctx, command(owner, "PATCH /api/v1/memories/"+memoryID), memoryID, record.Version, memory.Patch{CollectionIDs: memory.Optional[[]string]{Set: true, Value: &ids}}, keyring())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	denied(viewer)
	if _, err := store.Pool.Exec(ctx, `UPDATE app.attachment_slots SET state='FAILED' WHERE id=$1`, photo); err != nil {
		t.Fatal(err)
	}
	if err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		pins, err := repo.MapMemories(ctx, owner, memory.Filter{Owner: "me"}, memory.Bounds{West: -180, East: 180, South: -90, North: 90}, 12, keyring())
		if err == nil && (len(pins) != 1 || pins[0].Preview == nil || pins[0].Preview.AssetID != video) {
			t.Fatal("video-only cover did not use a poster", pins)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func TestAlbumCategoriesBlocksAndForeignOwnership(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner, member, friend := seed(t, store, dir), seed(t, store, dir), seed(t, store, dir)
	category, group := uuid.NewString(), uuid.NewString()
	for _, peer := range []string{member, friend} {
		if _, err := store.Pool.Exec(ctx, `INSERT INTO app.friendships(user_low_id,user_high_id,requested_by,state,accepted_at)
            VALUES(least($1::uuid,$2::uuid),greatest($1::uuid,$2::uuid),$1,'ACCEPTED',now())`, owner, peer); err != nil {
			t.Fatal(err)
		}
	}
	for _, statement := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO app.access_categories(id,owner_id,name,normalized_name) VALUES($1,$2,'Family','family')`, []any{category, owner}},
		{`INSERT INTO app.audience_groups(id,owner_id,name,normalized_name) VALUES($1,$2,'Family','family')`, []any{group, owner}},
		{`INSERT INTO app.audience_group_members(owner_id,group_id,member_user_id) VALUES($1,$2,$3)`, []any{owner, group, member}},
		{`INSERT INTO app.category_group_grants(owner_id,category_id,group_id) VALUES($1,$2,$3)`, []any{owner, category, group}},
	} {
		if _, err := store.Pool.Exec(ctx, statement.sql, statement.args...); err != nil {
			t.Fatal(err)
		}
	}
	var albumID, memoryID string
	if err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		out, err := repo.CreateLibrary(ctx, command(owner, "POST /api/v1/collections"), library.Collection, library.Input{Title: "Family album", CategoryID: category})
		if err != nil {
			return err
		}
		albumID = out.ID
		out, err = repo.CreateMemory(ctx, command(owner, "POST /api/v1/memories"), memory.Input{Title: "Family memory", CollectionIDs: []string{albumID}, Location: &memory.Location{Lon: 12, Lat: 23, Source: "MANUAL"}})
		memoryID = out.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Pool.Exec(ctx, `UPDATE app.memories SET state='PUBLISHED' WHERE id=$1`, memoryID); err != nil {
		t.Fatal(err)
	}
	visible := func(actor string, want bool) {
		t.Helper()
		err := scoped(t, store, dir, actor, func(repo *postgres.Store) error { _, err := repo.Memory(ctx, actor, memoryID); return err })
		if want && err != nil || !want && fault.Code(err) != "resource_not_found" {
			t.Fatalf("viewer permission: allowed=%v err=%v", want, err)
		}
	}
	visible(member, true)
	visible(friend, false)
	if _, err := store.Pool.Exec(ctx, `INSERT INTO app.user_blocks(blocker_id,blocked_id) VALUES($1,$2)`, owner, member); err != nil {
		t.Fatal(err)
	}
	visible(member, false)
	var foreignCategory string
	if err := store.Pool.QueryRow(ctx, `SELECT id::text FROM app.access_categories WHERE owner_id=$1 AND is_private_system`, friend).Scan(&foreignCategory); err != nil {
		t.Fatal(err)
	}
	err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		_, err := repo.CreateLibrary(ctx, command(owner, "POST /api/v1/collections"), library.Collection, library.Input{Title: "Invalid album", CategoryID: foreignCategory})
		return err
	})
	if fault.Code(err) != "resource_not_found" {
		t.Fatal("foreign audience category accepted", err)
	}
	if err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		nodes, err := repo.Library(ctx, owner, library.Collection, albumID)
		if err != nil {
			return err
		}
		out, err := repo.UpdateLibrary(ctx, command(owner, "PATCH /api/v1/collections/"+albumID), albumID, nodes[0].Version, library.Collection, library.Input{Title: nodes[0].Name, ShareWithFriends: true}, keyring())
		if err == nil && out.OperationID == "" {
			t.Fatal("audience change lacks replay restriction")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	visible(friend, true)
	visible(member, false)
}
