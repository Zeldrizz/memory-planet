//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/google/uuid"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
)

func summaryFixture(t *testing.T, count int, escaped bool) (*postgres.Store, directory, string, []string) {
	t.Helper()
	store := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, store, dir)
	letter := "Я"
	if escaped {
		letter = "<"
	}
	ids := make([]string, 0, count)
	err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		for range count {
			out, err := repo.CreateMemory(context.Background(), command(owner, "POST /api/v1/memories"), memory.Input{
				Title: strings.Repeat(letter, 200), Body: strings.Repeat(letter, 16384),
				Location: &memory.Location{Lon: 69.25, Lat: 41.31, Source: "MANUAL", Label: strings.Repeat(letter, 500)},
				Capture:  &memory.CaptureTime{Local: "2026-01-02T03:04:05", Timezone: "UTC", Status: "KNOWN_ZONE", Precision: "INSTANT", Source: "MANUAL"},
			})
			if err != nil {
				return err
			}
			ids = append(ids, out.ID)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return store, dir, owner, ids
}

func summaryPage(t *testing.T, store *postgres.Store, dir directory, actor string, limit int, cursor string) memory.Page {
	t.Helper()
	var page memory.Page
	err := scoped(t, store, dir, actor, func(repo *postgres.Store) error {
		var err error
		page, err = repo.ListMemories(context.Background(), actor, memory.Filter{Owner: "me"}, limit, cursor, keyring())
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return page
}

func TestMemoryListSelectsSummariesAndKeepsFullCard(t *testing.T) {
	ctx := context.Background()
	store, dir, owner, ids := summaryFixture(t, 50, false)
	asset, variant := uuid.NewString(), uuid.NewString()
	descriptor, _ := json.Marshal(map[string]any{"variants": []map[string]any{{"id": variant, "role": "THUMBNAIL", "mime": "image/webp", "bytes": 100, "width": 64, "height": 64}}})
	if _, err := store.Pool.Exec(ctx, `INSERT INTO app.attachment_slots
        (id,owner_id,memory_id,state,kind,display_name,position,memory_generation,owner_generation,descriptor)
        VALUES($1,$2,$3,'READY','IMAGE','Synthetic image',0,1,1,$4)`, asset, owner, ids[0], descriptor); err != nil {
		t.Fatal(err)
	}
	page := summaryPage(t, store, dir, owner, 50, "")
	if len(page.Items) != 50 || page.NextCursor != "" {
		t.Fatalf("full Cyrillic page lost rows: %d", len(page.Items))
	}
	raw, err := json.Marshal(page)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) > memory.ListBodyBudgetBytes {
		t.Fatalf("list body exceeds budget: %d", len(raw))
	}
	t.Logf("Cyrillic page: %d summaries, %d UTF-8 bytes", len(page.Items), len(raw))
	var body struct {
		Items []map[string]json.RawMessage `json:"items"`
	}
	if err = json.Unmarshal(raw, &body); err != nil {
		t.Fatal(err)
	}
	var covered bool
	for i, item := range page.Items {
		if utf8.RuneCountInString(item.BodyExcerpt) != 280 || utf8.RuneCountInString(item.Location.Label) != 300 {
			t.Fatal("SQL summary limits not applied")
		}
		if item.CreatorName == "" || item.Capture == nil || item.Capture.Local != "2026-01-02T03:04:05" {
			t.Fatal("list attribution/date lost")
		}
		for _, name := range []string{"body_markdown", "media", "tag_ids", "collection_ids", "category_id"} {
			if _, ok := body.Items[i][name]; ok {
				t.Fatalf("full detail field %q leaked into list", name)
			}
		}
		if item.ID == ids[0] {
			covered = item.Cover != nil && item.Cover.AssetID == asset && item.Cover.VariantID == variant
			if covered {
				assertPreviewOwner(t, *item.Cover, owner)
			}
		}
	}
	if !covered {
		t.Fatal("ready attachment was not projected as a single cover")
	}
	err = scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		full, e := repo.Memory(ctx, owner, ids[0])
		if e != nil {
			return e
		}
		if utf8.RuneCountInString(full.Body) != 16384 || utf8.RuneCountInString(full.Location.Label) != 500 || len(full.Media) != 1 {
			t.Fatal("summary changed the full card")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.Pool.Exec(ctx, `UPDATE app.memories SET state='TRASHED' WHERE id=$1`, ids[0]); err != nil {
		t.Fatal(err)
	}
	err = scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		trash, e := repo.ListMemories(ctx, owner, memory.Filter{Owner: "me", State: "trashed"}, 50, "", keyring())
		if e != nil {
			return e
		}
		if len(trash.Items) != 1 {
			t.Fatal("trashed item missing")
		}
		item := trash.Items[0]
		if item.BodyExcerpt != "" || item.Location != nil || item.Capture != nil || item.Cover != nil {
			t.Fatal("trash list exposed erased content")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestMemorySummaryPagingKeepsTiesAndBindsActorAndFilters(t *testing.T) {
	store, dir, owner, ids := summaryFixture(t, 37, false)
	if _, err := store.Pool.Exec(context.Background(), `UPDATE app.memories SET created_at='2025-01-01T00:00:00Z' WHERE owner_id=$1`, owner); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	cursor := ""
	firstCursor := ""
	for attempts := 0; attempts < 10; attempts++ {
		page := summaryPage(t, store, dir, owner, 7, cursor)
		for _, item := range page.Items {
			if seen[item.ID] {
				t.Fatal("duplicate tuple at page boundary")
			}
			seen[item.ID] = true
		}
		if firstCursor == "" {
			firstCursor = page.NextCursor
		}
		cursor = page.NextCursor
		if cursor == "" {
			break
		}
	}
	if len(seen) != len(ids) || cursor != "" {
		t.Fatalf("paging omitted rows: %d/%d", len(seen), len(ids))
	}
	for _, tc := range []struct {
		actor  string
		filter memory.Filter
	}{
		{uuid.NewString(), memory.Filter{Owner: "me"}},
		{owner, memory.Filter{Owner: "me", Query: "changed"}},
		{owner, memory.Filter{Owner: "friends"}},
	} {
		_, err := store.ListMemories(context.Background(), tc.actor, tc.filter, 7, firstCursor, keyring())
		if fault.Code(err) != "invalid_cursor" {
			t.Fatalf("cursor context was accepted: %v", err)
		}
	}
}

func TestMemorySummaryByteBudgetContinuesWithoutLosingEscapedRows(t *testing.T) {
	store, dir, owner, ids := summaryFixture(t, 60, true)
	seen := map[string]bool{}
	cursor := ""
	pages := 0
	for pages < 10 {
		page := summaryPage(t, store, dir, owner, 50, cursor)
		raw, err := json.Marshal(page)
		if err != nil {
			t.Fatal(err)
		}
		if len(raw) > memory.ListBodyBudgetBytes {
			t.Fatalf("escaped response exceeds budget: %d", len(raw))
		}
		if pages == 0 && (len(page.Items) >= 50 || page.NextCursor == "") {
			t.Fatal("byte budget did not create a continuation")
		}
		for _, item := range page.Items {
			if seen[item.ID] {
				t.Fatal("duplicate after byte-limited page")
			}
			seen[item.ID] = true
		}
		cursor = page.NextCursor
		pages++
		if cursor == "" {
			break
		}
	}
	if len(seen) != len(ids) || cursor != "" {
		t.Fatalf("byte budget lost rows: %d/%d", len(seen), len(ids))
	}
	t.Logf("Escaped content: %d complete rows across %d bounded pages", len(seen), pages)
}

func TestMemoryCardWireSizeForDocumentedReadProfile(t *testing.T) {
	ctx := context.Background()
	store, dir, owner, ids := summaryFixture(t, 1, false)
	for i := range 10 {
		variants := []map[string]any{}
		for _, role := range []string{"THUMBNAIL", "DISPLAY"} {
			variants = append(variants, map[string]any{"id": uuid.NewString(), "role": role, "mime": "image/webp", "bytes": 100000, "width": 1920, "height": 1080})
		}
		descriptor, _ := json.Marshal(map[string]any{"variants": variants, "original_available": true})
		_, err := store.Pool.Exec(ctx, `INSERT INTO app.attachment_slots
            (id,owner_id,memory_id,state,kind,display_name,caption,position,memory_generation,owner_generation,descriptor)
            VALUES($1,$2,$3,'READY','IMAGE',$4,$5,$6,1,1,$7)`, uuid.NewString(), owner, ids[0], strings.Repeat("Ф", 32), strings.Repeat("П", 32), i, descriptor)
		if err != nil {
			t.Fatal(err)
		}
	}
	err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		card, err := repo.Memory(ctx, owner, ids[0])
		if err != nil {
			return err
		}
		if len(card.Body) != 32768 || len(card.Media) != 10 {
			t.Fatal("wrong full-card workload profile")
		}
		raw, err := json.Marshal(card)
		if err != nil {
			return err
		}
		// Profile: 32 KiB UTF-8 prose, ten images with both derived variants,
		// short names/captions, plus 4 kB for request and HTTP headers.
		if len(raw)+4096 > 48000 {
			t.Fatalf("full-card read profile exceeds 48 kB: %d body bytes", len(raw))
		}
		t.Logf("Full card: 32768 UTF-8 text bytes, 10 image descriptors, %d JSON bytes; %d including HTTP reserve", len(raw), len(raw)+4096)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
