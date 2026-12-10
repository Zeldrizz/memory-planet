//go:build integration

package postgres_test

import (
	"context"
	"reflect"
	"testing"
	"time"

	identity "memoryplanet/contracts/identity"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
)

func TestMemoryAttributionActivityPaginationAndRevocation(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner, editor, stranger := seed(t, store, dir), seed(t, store, dir), seed(t, store, dir)
	if _, err := store.Pool.Exec(ctx, `INSERT INTO app.friendships(user_low_id,user_high_id,requested_by,state,accepted_at)
        VALUES(least($1::uuid,$2::uuid),greatest($1::uuid,$2::uuid),$1,'ACCEPTED',now())`, owner, editor); err != nil {
		t.Fatal(err)
	}
	scope := func(actor string, fn func(*postgres.Store) error) {
		t.Helper()
		if err := scoped(t, store, dir, actor, fn); err != nil {
			t.Fatal(err)
		}
	}
	var album, id string
	scope(owner, func(repo *postgres.Store) error {
		out, err := repo.CreateLibrary(ctx, command(owner, "POST /api/v1/collections"), library.Collection, library.Input{Title: "Together", Members: []library.Member{{UserID: editor, Role: "editor"}}})
		album = out.ID
		return err
	})
	scope(editor, func(repo *postgres.Store) error {
		out, err := repo.CreateMemory(ctx, command(editor, "POST /api/v1/memories"), memory.Input{Title: "By a friend", CollectionIDs: []string{album}, Location: &memory.Location{Lon: 10, Lat: 20, Source: "MANUAL"}})
		id = out.ID
		return err
	})
	read := func(actor string) memory.Record {
		var record memory.Record
		scope(actor, func(repo *postgres.Store) error { var err error; record, err = repo.Memory(ctx, actor, id); return err })
		return record
	}
	if record := read(owner); record.OwnerID != owner || record.CreatedBy == nil || *record.CreatedBy != editor {
		t.Fatal("creator and storage owner were conflated", record)
	}
	scope(owner, func(repo *postgres.Store) error {
		_, err := repo.PatchMemory(ctx, command(owner, "PATCH /api/v1/memories/"+id), id, read(owner).Version, memory.Patch{Body: albumPatch("A private description")}, keyring())
		return err
	})
	if record := read(editor); record.CreatedBy == nil || *record.CreatedBy != editor || record.OwnerID != owner {
		t.Fatal("edit overwrote creator or owner")
	}
	// A successful asynchronous upload must retain the editor after its request ends.
	var uploadID string
	scope(editor, func(repo *postgres.Store) error {
		out, err := repo.StartUpload(ctx, command(editor, "POST /api/v1/memories/"+id+"/uploads"), id, uploads.Input{Filename: "private-name.jpg", MIME: "image/jpeg", Bytes: 100, SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}, 0)
		uploadID = out.ID
		return err
	})
	work, err := store.UploadPreparation(ctx, uploadID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.Pool.Exec(ctx, `DELETE FROM app.idempotency_records WHERE resource_id=$1`, uploadID); err != nil {
		t.Fatal(err)
	}
	prepared := uploads.Prepared{Fence: work.Preparation.Fence, RequestHash: work.Preparation.RequestHash}
	for range 2 {
		if err = store.CompleteUploadBinding(ctx, prepared); err != nil {
			t.Fatal(err)
		}
	}
	var first paging.Page[memory.Activity]
	q, err := paging.Decode(keyring(), editor, "activity:"+id, "", 1, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	scope(editor, func(repo *postgres.Store) error {
		items, err := repo.MemoryActivity(ctx, editor, id, q)
		if err != nil {
			return err
		}
		first, err = paging.Complete(keyring(), q, items, func(item memory.Activity) string { return item.Key() })
		return err
	})
	if len(first.Items) != 1 || first.Items[0].Action != "attachment.bound" || first.Items[0].ActorID == nil || *first.Items[0].ActorID != editor || first.NextCursor == "" {
		t.Fatal("upload attribution, replay or pagination failed", first)
	}
	q, err = paging.Decode(keyring(), editor, "activity:"+id, first.NextCursor, 10, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	scope(editor, func(repo *postgres.Store) error {
		items, err := repo.MemoryActivity(ctx, editor, id, q)
		if err != nil {
			return err
		}
		if len(items) != 2 || items[0].Action != "memory.updated" || items[0].ActorID == nil || *items[0].ActorID != owner || !reflect.DeepEqual(items[0].Fields, []string{"body_markdown"}) || *items[1].ActorID != editor {
			t.Fatal("history order, field attribution or page boundary failed", items)
		}
		return nil
	})
	caption := "A private caption"
	scope(editor, func(repo *postgres.Store) error {
		_, err := repo.UpdateMedia(ctx, command(editor, "PATCH /api/v1/media/"+prepared.Fence.AssetID), prepared.Fence.AssetID, 1, &caption, nil)
		return err
	})
	scope(owner, func(repo *postgres.Store) error {
		items, err := repo.MemoryActivity(ctx, owner, id, paging.Query{Limit: 1, Cutoff: time.Now()})
		if err != nil {
			return err
		}
		if items[0].Action != "media.updated" || *items[0].ActorID != editor || !reflect.DeepEqual(items[0].Fields, []string{"caption"}) {
			t.Fatal("caption edit was attributed incorrectly", items)
		}
		return nil
	})
	for _, actor := range []string{stranger} {
		err = scoped(t, store, dir, actor, func(repo *postgres.Store) error { _, err := repo.MemoryActivity(ctx, actor, id, q); return err })
		if fault.Code(err) != "resource_not_found" {
			t.Fatal("activity leaked to stranger", err)
		}
	}
	if _, err = store.Pool.Exec(ctx, `DELETE FROM app.collection_members WHERE collection_id=$1`, album); err != nil {
		t.Fatal(err)
	}
	err = scoped(t, store, dir, editor, func(repo *postgres.Store) error { _, err := repo.MemoryActivity(ctx, editor, id, q); return err })
	if fault.Code(err) != "resource_not_found" {
		t.Fatal("continuation bypassed revoked access", err)
	}
	// Erased participants never reappear under their former public name.
	if _, err = store.Pool.Exec(ctx, `UPDATE app.subjects SET state='DELETED',tombstoned=true WHERE id=$1`, editor); err != nil {
		t.Fatal(err)
	}
	if record := read(owner); record.CreatorName != "" {
		t.Fatal("erased creator name leaked")
	}
	scope(owner, func(repo *postgres.Store) error {
		items, err := repo.MemoryActivity(ctx, owner, id, paging.Query{Limit: 100, Cutoff: time.Now()})
		if err != nil {
			return err
		}
		for _, item := range items {
			if item.ActorID != nil && *item.ActorID == editor && item.ActorName != "" {
				t.Fatal("erased actor name leaked")
			}
		}
		return nil
	})
}
