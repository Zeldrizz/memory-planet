//go:build integration

package postgres_test

import (
	"context"
	"testing"

	identity "memoryplanet/contracts/identity"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
)

func albumPatch[T any](value T) memory.Optional[T] {
	return memory.Optional[T]{Set: true, Value: &value}
}

func TestAlbumMembersOwnershipRevocationAndUploads(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner, editor, viewer, other := seed(t, store, dir), seed(t, store, dir), seed(t, store, dir), seed(t, store, dir)
	for _, friend := range []string{editor, viewer, other} {
		if _, err := store.Pool.Exec(ctx, `INSERT INTO app.friendships(user_low_id,user_high_id,requested_by,state,accepted_at) VALUES(least($1::uuid,$2::uuid),greatest($1::uuid,$2::uuid),$1,'ACCEPTED',now())`, owner, friend); err != nil {
			t.Fatal(err)
		}
	}
	scope := func(actor string, fn func(*postgres.Store) error) {
		t.Helper()
		if err := scoped(t, store, dir, actor, fn); err != nil {
			t.Fatal(err)
		}
	}
	read := func(actor, id string) memory.Record {
		t.Helper()
		var result memory.Record
		scope(actor, func(repo *postgres.Store) error {
			var err error
			result, err = repo.Memory(ctx, actor, id)
			return err
		})
		return result
	}
	hidden := func(actor, id string) {
		t.Helper()
		err := scoped(t, store, dir, actor, func(repo *postgres.Store) error {
			_, err := repo.Memory(ctx, actor, id)
			return err
		})
		if fault.Code(err) != "resource_not_found" {
			t.Fatalf("expected concealed memory, got %v", err)
		}
	}
	members := []library.Member{{UserID: editor, Role: "editor"}, {UserID: viewer, Role: "viewer"}}
	var album, original, contribution string
	scope(owner, func(repo *postgres.Store) error {
		out, err := repo.CreateLibrary(ctx, command(owner, "POST /api/v1/collections"), library.Collection, library.Input{Title: "Shared memories", Members: members})
		album = out.ID
		return err
	})
	create := func(actor string) string {
		t.Helper()
		var id string
		scope(actor, func(repo *postgres.Store) error {
			out, err := repo.CreateMemory(ctx, command(actor, "POST /api/v1/memories"), memory.Input{Title: "A shared memory", CollectionIDs: []string{album}, Location: &memory.Location{Lon: 12, Lat: 22, Source: "MANUAL"}})
			id = out.ID
			return err
		})
		return id
	}
	publish := func(actor, id string) {
		t.Helper()
		record := read(actor, id)
		scope(actor, func(repo *postgres.Store) error {
			_, err := repo.TransitionMemory(ctx, command(actor, "POST /api/v1/memories/"+id+"/publish"), id, record.Version, "publish", keyring())
			return err
		})
	}
	original = create(owner)
	hidden(viewer, original)
	hidden(other, original)
	publish(owner, original)
	if read(viewer, original).CanEdit {
		t.Fatal("viewer obtained editor permissions")
	}
	hidden(other, original)
	list := func(actor, who, collection string) memory.Page {
		t.Helper()
		var page memory.Page
		scope(actor, func(repo *postgres.Store) error {
			var err error
			page, err = repo.ListMemories(ctx, actor, memory.Filter{Owner: who, CollectionID: collection}, 100, "", keyring())
			return err
		})
		return page
	}
	if len(list(viewer, "all", "").Items) != 0 || len(list(viewer, "me", "").Items) != 0 || len(list(viewer, "friends", album).Items) != 1 {
		t.Fatal("viewer feed policy violated")
	}
	if len(list(editor, "me", "").Items) != 1 {
		t.Fatal("co-owned memory absent from personal library")
	}
	contribution = create(editor)
	if record := read(editor, contribution); record.OwnerID != owner || !record.CanEdit {
		t.Fatal("new memory did not belong to album creator", record.OwnerID)
	}
	hidden(viewer, contribution)
	publish(editor, contribution)
	if len(list(editor, "me", "").Items) != 2 || len(list(viewer, "friends", album).Items) != 2 {
		t.Fatal("published contribution missing")
	}
	scope(editor, func(repo *postgres.Store) error {
		record := read(owner, original)
		_, err := repo.PatchMemory(ctx, command(editor, "PATCH /api/v1/memories/"+original), original, record.Version, memory.Patch{Title: albumPatch("Edited by co-owner")}, keyring())
		return err
	})
	if read(owner, original).Title != "Edited by co-owner" {
		t.Fatal("edit not persisted in owner's library")
	}
	// Album settings remain creator-only, even for editors.
	err := scoped(t, store, dir, editor, func(repo *postgres.Store) error {
		albums, e := repo.Library(ctx, editor, library.Collection, album)
		if e != nil {
			return e
		}
		if len(albums[0].Members) != 0 {
			t.Fatal("other people's sharing list leaked")
		}
		_, e = repo.UpdateLibrary(ctx, command(editor, "PATCH /api/v1/collections/"+album), album, albums[0].Version, library.Collection, library.Input{Title: "Take over", Members: []library.Member{}}, keyring())
		return e
	})
	if fault.Code(err) != "resource_not_found" {
		t.Fatal("co-owner changed sharing", err)
	}
	for _, actor := range []string{viewer, other} {
		err := scoped(t, store, dir, actor, func(repo *postgres.Store) error {
			_, e := repo.CreateMemory(ctx, command(actor, "POST /api/v1/memories"), memory.Input{Title: "Denied", CollectionIDs: []string{album}})
			return e
		})
		if fault.Code(err) != "operation_not_allowed" {
			t.Fatal("read-only/non-member created memory", err)
		}
	}
	personal := emptyMemory(t, store, dir, editor)
	personalRecord := read(editor, personal)
	err = scoped(t, store, dir, editor, func(repo *postgres.Store) error {
		_, e := repo.PatchMemory(ctx, command(editor, "PATCH /api/v1/memories/"+personal), personal, personalRecord.Version, memory.Patch{CollectionIDs: albumPatch([]string{album})}, keyring())
		return e
	})
	if fault.Code(err) != "operation_not_allowed" {
		t.Fatal("personal record silently linked to another storage owner", err)
	}
	var uploadID string
	scope(editor, func(repo *postgres.Store) error {
		out, e := repo.StartUpload(ctx, command(editor, "POST /api/v1/memories/"+contribution+"/uploads"), contribution, uploads.Input{Filename: "shared.jpg", MIME: "image/jpeg", Bytes: 123, SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}, 1<<30)
		uploadID = out.ID
		return e
	})
	work, err := store.UploadPreparation(ctx, uploadID)
	if err != nil {
		t.Fatal(err)
	}
	if work.Preparation.Fence.OwnerID != owner {
		t.Fatal("upload charged collaborator instead of album creator")
	}
	if err = store.CompleteUploadBinding(ctx, uploads.Prepared{Fence: work.Preparation.Fence, RequestHash: work.Preparation.RequestHash}); err != nil {
		t.Fatal(err)
	}
	scope(editor, func(repo *postgres.Store) error {
		proof, e := repo.AuthorizeUpload(ctx, editor, uploadID, true)
		if e == nil && (!proof.Mutable || proof.Fence.OwnerID != owner) {
			t.Fatal("wrong transfer proof")
		}
		return e
	})
	var pending int
	if err = store.Pool.QueryRow(ctx, `SELECT count(*) FROM app.idempotency_records WHERE actor_id=$1 AND resource_id=$2 AND state='PENDING'`, editor, uploadID).Scan(&pending); err != nil || pending != 0 {
		t.Fatal("collaborator upload idempotency left pending", err)
	}
	if _, err = store.ApplyAttachment(ctx, readyResult(work.Preparation.Fence), dir.statuses[owner]); err != nil {
		t.Fatal(err)
	}
	scope(editor, func(repo *postgres.Store) error {
		_, e := repo.UpdateMedia(ctx, command(editor, "PATCH /api/v1/media/"+work.Preparation.Fence.AssetID), work.Preparation.Fence.AssetID, 2, ptr("Shared photo"), nil)
		return e
	})
	// Concurrent saves still obey the record's If-Match version.
	record := read(owner, original)
	results := make(chan error, 2)
	for _, actor := range []string{owner, editor} {
		go func(actor string) {
			results <- scoped(t, store, dir, actor, func(repo *postgres.Store) error {
				_, e := repo.PatchMemory(ctx, command(actor, "PATCH /api/v1/memories/"+original), original, record.Version, memory.Patch{Title: albumPatch(actor)}, keyring())
				return e
			})
		}(actor)
	}
	succeeded, conflicted := 0, 0
	for range 2 {
		e := <-results
		if e == nil {
			succeeded++
		} else if fault.Code(e) == "version_conflict" {
			conflicted++
		} else {
			t.Fatal(e)
		}
	}
	if succeeded != 1 || conflicted != 1 {
		t.Fatal("concurrent edit was silently overwritten")
	}
	// Downgrade preserves viewing, removes personal-feed entries and write access.
	update := func(grants []library.Member) {
		t.Helper()
		scope(owner, func(repo *postgres.Store) error {
			albums, e := repo.Library(ctx, owner, library.Collection, album)
			if e != nil {
				return e
			}
			_, e = repo.UpdateLibrary(ctx, command(owner, "PATCH /api/v1/collections/"+album), album, albums[0].Version, library.Collection, library.Input{Title: "Shared memories", Members: grants}, keyring())
			return e
		})
	}
	update([]library.Member{{UserID: editor, Role: "viewer"}})
	if read(editor, contribution).CanEdit || len(list(editor, "me", "").Items) != 1 || len(list(editor, "friends", album).Items) != 2 {
		t.Fatal("downgrade did not remove co-ownership")
	}
	err = scoped(t, store, dir, editor, func(repo *postgres.Store) error {
		_, err := repo.AuthorizeUpload(ctx, editor, uploadID, true)
		return err
	})
	if fault.Code(err) != "resource_not_found" {
		t.Fatal("downgraded user retained upload access", err)
	}
	hidden(viewer, original)
	update([]library.Member{})
	hidden(editor, contribution)
	if read(owner, contribution).OwnerID != owner {
		t.Fatal("revocation removed owner's contribution")
	}
	// Privacy replay must clear grants, even when restoring an older shared copy.
	update(members)
}

func ptr(value string) *string { return &value }

func TestAlbumEditorCannotChangePrivateClassifications(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, store, dir)
	editor := seed(t, store, dir)
	outsider := seed(t, store, dir)
	if _, err := store.Pool.Exec(ctx, `
        INSERT INTO app.friendships(user_low_id,user_high_id,requested_by,state,accepted_at)
        VALUES(least($1::uuid,$2::uuid),greatest($1::uuid,$2::uuid),$1,'ACCEPTED',now())`, owner, editor); err != nil {
		t.Fatal(err)
	}

	var album, privateAlbum, id string
	if err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		shared, err := repo.CreateLibrary(ctx, command(owner, "POST /api/v1/collections"), library.Collection,
			library.Input{Title: "Shared", Members: []library.Member{{UserID: editor, Role: "editor"}}})
		if err != nil {
			return err
		}
		album = shared.ID
		private, err := repo.CreateLibrary(ctx, command(owner, "POST /api/v1/collections"), library.Collection,
			library.Input{Title: "Private"})
		if err != nil {
			return err
		}
		privateAlbum = private.ID
		created, err := repo.CreateMemory(ctx, command(owner, "POST /api/v1/memories"), memory.Input{
			Title: "Shared content with private classification", CollectionIDs: []string{album, privateAlbum},
			Location: &memory.Location{Lon: 10, Lat: 20, Source: "MANUAL"},
		})
		if err != nil {
			return err
		}
		id = created.ID
		record, err := repo.Memory(ctx, owner, id)
		if err != nil {
			return err
		}
		_, err = repo.TransitionMemory(ctx, command(owner, "POST /api/v1/memories/"+id+"/publish"),
			id, record.Version, "publish", keyring())
		return err
	}); err != nil {
		t.Fatal(err)
	}

	read := func(actor string) memory.Record {
		t.Helper()
		var record memory.Record
		if err := scoped(t, store, dir, actor, func(repo *postgres.Store) error {
			var err error
			record, err = repo.Memory(ctx, actor, id)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return record
	}
	visible := read(editor)
	if len(visible.CollectionIDs) != 1 || visible.CollectionIDs[0] != album {
		t.Fatal("private album membership leaked")
	}
	if err := scoped(t, store, dir, editor, func(repo *postgres.Store) error {
		_, err := repo.PatchMemory(ctx, command(editor, "PATCH /api/v1/memories/"+id), id, visible.Version,
			memory.Patch{Title: albumPatch("Updated content")}, keyring())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	current := read(owner)
	if current.OwnerID != owner || len(current.CollectionIDs) != 2 {
		t.Fatal("editing dropped the owner's private classification")
	}
	for _, patch := range []memory.Patch{
		{CategoryID: albumPatch(current.CategoryID)},
		{TagIDs: albumPatch([]string{})},
		{CollectionIDs: albumPatch([]string{})},
	} {
		err := scoped(t, store, dir, editor, func(repo *postgres.Store) error {
			_, err := repo.PatchMemory(ctx, command(editor, "PATCH /api/v1/memories/"+id), id, current.Version, patch, keyring())
			return err
		})
		if fault.Code(err) != "operation_not_allowed" {
			t.Fatal("editor changed the owner's classifications", err)
		}
	}

	var operation string
	if err := scoped(t, store, dir, editor, func(repo *postgres.Store) error {
		result, err := repo.PatchMemory(ctx, command(editor, "PATCH /api/v1/memories/"+id), id, current.Version,
			memory.Patch{Location: albumPatch(memory.Location{Lon: 11, Lat: 21, Source: "MANUAL"})}, keyring())
		operation = result.OperationID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	var journalOwner string
	if err := store.Pool.QueryRow(ctx, `SELECT owner_id::text FROM app.privacy_intents WHERE id=$1`, operation).
		Scan(&journalOwner); err != nil || journalOwner != owner {
		t.Fatal("privacy restriction protects the wrong storage owner", err)
	}

	err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		_, err := repo.CreateLibrary(ctx, command(owner, "POST /api/v1/collections"), library.Collection,
			library.Input{Title: "Invalid access", Members: []library.Member{{UserID: outsider, Role: "editor"}}})
		return err
	})
	if fault.Code(err) != "validation_failed" {
		t.Fatal("grant accepted a non-friend", err)
	}
	if _, err := store.Pool.Exec(ctx, `INSERT INTO app.user_blocks(blocker_id,blocked_id) VALUES($1,$2)`, owner, editor); err != nil {
		t.Fatal(err)
	}
	err = scoped(t, store, dir, editor, func(repo *postgres.Store) error {
		_, err := repo.Memory(ctx, editor, id)
		return err
	})
	if fault.Code(err) != "resource_not_found" {
		t.Fatal("blocked editor retained access", err)
	}
}
