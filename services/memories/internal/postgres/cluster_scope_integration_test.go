//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
)

func TestClusterExpansionKeepsGridCellViewportAndCursorScope(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, store, dir)
	add := func(lon, lat float64) string {
		t.Helper()
		id := uuid.NewString()
		_, err := store.Pool.Exec(ctx, `INSERT INTO app.memories(id,owner_id,access_category_id,state,title,approved_location,location_source)
            SELECT $2,$1,id,'PUBLISHED','Cluster fixture',ST_SetSRID(ST_MakePoint($3,$4),4326),'MANUAL'
            FROM app.access_categories WHERE owner_id=$1 AND is_private_system`, owner, id, lon, lat)
		if err != nil {
			t.Fatal(err)
		}
		descriptor, _ := json.Marshal(map[string]any{"variants": []map[string]string{{"id": uuid.NewString(), "role": "THUMBNAIL"}}})
		_, err = store.Pool.Exec(ctx, `INSERT INTO app.attachment_slots
            (id,owner_id,memory_id,state,kind,display_name,position,memory_generation,owner_generation,descriptor)
            VALUES($1,$2,$3,'READY','IMAGE','Scope fixture',0,1,1,$4)`, id, owner, id, descriptor)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	a, b := add(10, 20), add(11, 21)
	neighbor := add(46, 20)
	clusters := func(bounds memory.Bounds) []memory.MapItem {
		t.Helper()
		var out []memory.MapItem
		err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
			var err error
			out, err = repo.MapMemories(ctx, owner, memory.Filter{Owner: "me"}, bounds, 0, keyring())
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	world := memory.Bounds{West: -180, East: 180, South: -90, North: 90}
	narrow := memory.Bounds{West: 9, East: 12, South: 19, North: 22}
	token := ""
	for _, item := range clusters(world) {
		if item.Count == 2 {
			token = item.Token
		}
	}
	if token == "" {
		t.Fatal("expected the two source points in one grid cell")
	}
	narrowToken := clusters(narrow)[0].Token
	// New data inside the signed cell is visible, even outside the old points'
	// bounding box. The original viewport and neighboring cell stay excluded.
	late := add(44, 40)
	boundary := add(45, 40)
	expand := func(token, cursor string, limit int) (memory.Page, error) {
		var page memory.Page
		err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
			var err error
			page, err = repo.ExpandCluster(ctx, owner, token, cursor, limit, keyring())
			return err
		})
		return page, err
	}
	first, err := expand(token, "", 1)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	cursor := ""
	for pageNo := 0; pageNo < 5; pageNo++ {
		page, err := expand(token, cursor, 1)
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range page.Items {
			if seen[item.ID] {
				t.Fatal("cluster paging duplicated a member")
			}
			seen[item.ID] = true
		}
		cursor = page.NextCursor
		if cursor == "" {
			break
		}
	}
	if len(seen) != 3 || !seen[a] || !seen[b] || !seen[late] || seen[neighbor] || seen[boundary] {
		t.Fatalf("wrong grid membership: %+v", seen)
	}
	page, err := expand(narrowToken, "", 50)
	if err != nil || len(page.Items) != 2 {
		t.Fatalf("original viewport escaped: %d %v", len(page.Items), err)
	}
	otherToken := ""
	for _, item := range clusters(world) {
		if item.Type == "cluster" && item.Token != token && item.Lon >= 45 {
			otherToken = item.Token
		}
	}
	if otherToken == "" || first.NextCursor == "" {
		t.Fatal("missing cursor isolation fixture")
	}
	if _, err = expand(otherToken, first.NextCursor, 1); fault.Code(err) != "invalid_cursor" {
		t.Fatal("cursor reused across grid cells", err)
	}
	preview := func(token, cursor string, limit int) (memory.PreviewPage, error) {
		var out memory.PreviewPage
		err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
			var err error
			out, err = repo.ClusterPreviews(ctx, owner, token, cursor, limit, keyring())
			return err
		})
		return out, err
	}
	covers, err := preview(token, "", 100)
	if err != nil || len(covers.Items) != 3 {
		t.Fatal("cover scope lost members", covers, err)
	}
	coverIDs := map[string]bool{}
	for _, cover := range covers.Items {
		coverIDs[cover.AssetID] = true
	}
	if !coverIDs[a] || !coverIDs[b] || !coverIDs[late] || coverIDs[neighbor] || coverIDs[boundary] {
		t.Fatal("cover escaped grid", coverIDs)
	}
	covers, err = preview(narrowToken, "", 100)
	if err != nil || len(covers.Items) != 2 {
		t.Fatal("cover escaped viewport", covers, err)
	}
	firstCover, err := preview(token, "", 1)
	if err != nil || firstCover.NextCursor == "" {
		t.Fatal("missing cover cursor", err)
	}
	if _, err = preview(otherToken, firstCover.NextCursor, 1); fault.Code(err) != "invalid_cursor" {
		t.Fatal("cover cursor reused in another cell", err)
	}
	if _, err = store.ExpandCluster(ctx, uuid.NewString(), token, "", 50, keyring()); fault.Code(err) != "invalid_cursor" {
		t.Fatal("cluster token reused by another actor", err)
	}
}
