//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/google/uuid"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
)

func TestClusterCoversRespectAudienceFiltersAndLifecycle(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner, viewer, outsider := seed(t, store, dir), seed(t, store, dir), seed(t, store, dir)
	if _, err := store.Pool.Exec(ctx, `INSERT INTO app.friendships(user_low_id,user_high_id,requested_by,state,accepted_at)
        VALUES(least($1::uuid,$2::uuid),greatest($1::uuid,$2::uuid),$1,'ACCEPTED',now())`, owner, viewer); err != nil {
		t.Fatal(err)
	}
	var album string
	if err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		result, err := repo.CreateLibrary(ctx, command(owner, "POST /api/v1/collections"), library.Collection,
			library.Input{Title: "Cluster album", ShareWithFriends: true})
		album = result.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	add := func(actor, state string, shared bool) (string, string) {
		t.Helper()
		var id string
		if err := scoped(t, store, dir, actor, func(repo *postgres.Store) error {
			input := memory.Input{Title: "Synthetic memory", Location: &memory.Location{Lon: 10, Lat: 20, Source: "MANUAL"}}
			if shared {
				input.CollectionIDs = []string{album}
			}
			result, err := repo.CreateMemory(ctx, command(actor, "POST /api/v1/memories"), input)
			id = result.ID
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.Pool.Exec(ctx, `UPDATE app.memories SET state=$2 WHERE id=$1`, id, state); err != nil {
			t.Fatal(err)
		}
		asset, variant := uuid.NewString(), uuid.NewString()
		descriptor, _ := json.Marshal(map[string]any{"variants": []map[string]string{{"id": variant, "role": "THUMBNAIL"}}})
		if _, err := store.Pool.Exec(ctx, `INSERT INTO app.attachment_slots
            (id,owner_id,memory_id,state,kind,display_name,position,memory_generation,owner_generation,descriptor)
            VALUES($1,$2,$3,'READY','IMAGE','Synthetic file',0,1,1,$4)`, asset, actor, id, descriptor); err != nil {
			t.Fatal(err)
		}
		return id, asset
	}
	allowed := map[string]bool{}
	for range 25 {
		_, asset := add(owner, "PUBLISHED", true)
		allowed[asset] = true
	}
	add(owner, "PUBLISHED", false) // Private neighbor at exactly the same coordinates.
	add(owner, "DRAFT", true)
	add(outsider, "PUBLISHED", false)
	bounds := memory.Bounds{West: 9, East: 11, South: 19, North: 21}
	query := func(actor string, filter memory.Filter) []memory.MapItem {
		t.Helper()
		var items []memory.MapItem
		if err := scoped(t, store, dir, actor, func(repo *postgres.Store) error {
			var err error
			items, err = repo.MapMemories(ctx, actor, filter, bounds, 14, keyring())
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return items
	}
	filter := memory.Filter{Owner: "friends", CollectionID: album}
	items := query(viewer, filter)
	if len(items) != 1 || items[0].Count != 25 || len(items[0].Previews) != 1 || items[0].Preview != nil {
		t.Fatalf("unexpected cluster: %+v", items)
	}
	for _, cover := range items[0].Previews {
		assertPreviewOwner(t, cover, owner)
		if !allowed[cover.AssetID] {
			t.Fatal("private, draft or foreign cover leaked", cover)
		}
	}
	collect := func(token string) []memory.MapPreview {
		t.Helper()
		covers := []memory.MapPreview{}
		cursor := ""
		for range 20 {
			var page memory.PreviewPage
			err := scoped(t, store, dir, viewer, func(repo *postgres.Store) error {
				var err error
				page, err = repo.ClusterPreviews(ctx, viewer, token, cursor, 7, keyring())
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			if len(page.Items) > 7 {
				t.Fatal("cover page limit ignored")
			}
			covers = append(covers, page.Items...)
			if page.NextCursor == "" {
				return covers
			}
			if page.NextCursor == cursor {
				t.Fatal("non-advancing cover cursor")
			}
			cursor = page.NextCursor
		}
		t.Fatal("cover pagination did not end")
		return nil
	}
	covers := collect(items[0].Token)
	if len(covers) != len(allowed) {
		t.Fatalf("cover page lost records: %d", len(covers))
	}
	seen := map[string]bool{}
	for _, cover := range covers {
		assertPreviewOwner(t, cover, owner)
		if !allowed[cover.AssetID] || seen[cover.AssetID] {
			t.Fatal("cover leaked or duplicated", cover)
		}
		seen[cover.AssetID] = true
	}
	if _, err := store.ClusterPreviews(ctx, uuid.NewString(), items[0].Token, "", 7, keyring()); fault.Code(err) != "invalid_cursor" {
		t.Fatal("foreign actor accepted", err)
	}
	if err := scoped(t, store, dir, viewer, func(repo *postgres.Store) error {
		page, err := repo.ClusterPreviews(ctx, viewer, items[0].Token, "", 1, keyring())
		if err != nil {
			return err
		}
		if _, err = repo.ExpandCluster(ctx, viewer, items[0].Token, page.NextCursor, 1, keyring()); fault.Code(err) != "invalid_cursor" {
			t.Fatal("cover cursor accepted by summary projection", err)
		}
		summary, err := repo.ExpandCluster(ctx, viewer, items[0].Token, "", 1, keyring())
		if err != nil {
			return err
		}
		if _, err = repo.ClusterPreviews(ctx, viewer, items[0].Token, summary.NextCursor, 1, keyring()); fault.Code(err) != "invalid_cursor" {
			t.Fatal("summary cursor accepted by cover projection", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	first := items[0].Previews
	again := query(viewer, filter)[0].Previews
	for i := range first {
		if first[i] != again[i] {
			t.Fatal("unstable preview order")
		}
	}
	if err := scoped(t, store, dir, viewer, func(repo *postgres.Store) error {
		page, err := repo.ExpandCluster(ctx, viewer, items[0].Token, "", 100, keyring())
		if err == nil && len(page.Items) != 25 {
			t.Fatal("cluster could not be opened without zoom", len(page.Items))
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	// Every eligible memory remains reachable through the separate cover pages.
	_, newest := add(owner, "PUBLISHED", true)
	allowed[newest] = true
	items = query(viewer, filter)
	if items[0].Count != 26 || len(items[0].Previews) != 1 {
		t.Fatal("additional cluster cover was truncated", items)
	}
	for _, cover := range items[0].Previews {
		if !allowed[cover.AssetID] {
			t.Fatal("cover leaked")
		}
	}
	if got := collect(items[0].Token); len(got) != 26 {
		t.Fatal("new cover was truncated", len(got))
	}
	if items := query(viewer, memory.Filter{Owner: "friends", CollectionID: uuid.NewString()}); len(items) != 0 {
		t.Fatal("album filter ignored")
	}
	if items := query(viewer, memory.Filter{Owner: "friends", CollectionID: album, Query: "absent title"}); len(items) != 0 {
		t.Fatal("search filter ignored")
	}
	if _, err := store.Pool.Exec(ctx, `UPDATE app.attachment_slots SET state='FAILED' WHERE id=$1`, newest); err != nil {
		t.Fatal(err)
	}
	items = query(viewer, filter)
	for _, cover := range items[0].Previews {
		if cover.AssetID == newest {
			t.Fatal("failed attachment shown")
		}
	}
	if _, err := store.Pool.Exec(ctx, `UPDATE app.attachment_slots SET terminal=true WHERE owner_id=$1`, owner); err != nil {
		t.Fatal(err)
	}
	items = query(viewer, filter)
	if got := collect(items[0].Token); len(got) != 0 {
		t.Fatal("terminal covers paged", got)
	}
	if len(items[0].Previews) != 0 {
		t.Fatal("terminal attachment shown")
	}
	if _, err := store.Pool.Exec(ctx, `UPDATE app.attachment_slots SET terminal=false WHERE owner_id=$1`, owner); err != nil {
		t.Fatal(err)
	}
	if got := collect(items[0].Token); len(got) != 25 {
		t.Fatal("fixture did not restore covers before revocation", len(got))
	}
	if _, err := store.Pool.Exec(ctx, `DELETE FROM app.friendships WHERE user_low_id=least($1::uuid,$2::uuid) AND user_high_id=greatest($1::uuid,$2::uuid)`, owner, viewer); err != nil {
		t.Fatal(err)
	}
	if got := collect(items[0].Token); len(got) != 0 {
		t.Fatal("revoked covers paged", got)
	}
	if items := query(viewer, filter); len(items) != 0 {
		t.Fatal("revoked audience retained previews")
	}
}

func TestMapClustersUseStableNestedLevels(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, store, dir)
	oldCell := 360 / math.Pow(2, 17)
	if err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		for _, fraction := range []float64{0.1, 0.9} {
			result, err := repo.CreateMemory(ctx, command(owner, "POST /api/v1/memories"), memory.Input{
				Title: "Nearby points", Location: &memory.Location{Lon: -180 + fraction*oldCell, Lat: 0, Source: "MANUAL"}})
			if err != nil {
				return err
			}
			if _, err = repo.Pool.Exec(ctx, `UPDATE app.memories SET state='PUBLISHED' WHERE id=$1`, result.ID); err != nil {
				return err
			}
		}
		bounds := memory.Bounds{West: -180, East: -179, South: -1, North: 1}
		items, err := repo.MapMemories(ctx, owner, memory.Filter{Owner: "me"}, bounds, 14, keyring())
		if err != nil {
			return err
		}
		if len(items) != 1 || items[0].Count != 2 {
			t.Fatal("fixture must start clustered", items)
		}
		for _, zoom := range []float64{14.01, 14.5, 14.99} {
			items, err = repo.MapMemories(ctx, owner, memory.Filter{Owner: "me"}, bounds, zoom, keyring())
			if err != nil {
				return err
			}
			if len(items) != 1 || items[0].Count != 2 {
				t.Fatal("fractional zoom changed membership", zoom, items)
			}
		}
		items, err = repo.MapMemories(ctx, owner, memory.Filter{Owner: "me"}, bounds, 15, keyring())
		if err == nil && (len(items) != 2 || items[0].Count != 1 || items[1].Count != 1) {
			t.Fatal("next nested level did not split points", items)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func TestMapSeparatesNearbyLocationsAtMaximumCameraZoom(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, store, dir)
	if err := scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		for _, latitude := range []float64{0, 41.31, 60} {
			for _, distance := range []float64{20, 25, 30} {
				// Place the pair inside a coarse cell where possible. A diagonal
				// pair can remain grouped at level 18 despite being over 20m apart.
				cell := 360 / math.Pow(2, 21)
				west := -180 + math.Floor((69.28+180)/cell)*cell
				south := -90 + math.Floor((latitude+90)/cell)*cell
				lon, lat := west+0.05*cell, south+0.05*cell
				deltaLat := distance / (6371008.8 * math.Sqrt2) * 180 / math.Pi
				deltaLon := deltaLat / math.Cos(lat*math.Pi/180)
				ids := []string{}
				for _, point := range [][2]float64{{lon, lat}, {lon + deltaLon, lat + deltaLat}} {
					result, err := repo.CreateMemory(ctx, command(owner, "POST /api/v1/memories"), memory.Input{
						Title: "Nearby points", Location: &memory.Location{Lon: point[0], Lat: point[1], Source: "MANUAL"}})
					if err != nil {
						return err
					}
					ids = append(ids, result.ID)
				}
				if _, err := repo.Pool.Exec(ctx, `UPDATE app.memories SET state='PUBLISHED' WHERE id=ANY($1::uuid[])`, ids); err != nil {
					return err
				}
				bounds := memory.Bounds{West: lon - cell, East: lon + 4*cell, South: lat - cell, North: lat + 4*cell}
				filter := memory.Filter{Owner: "me"}
				items, err := repo.MapMemories(ctx, owner, filter, bounds, 19, keyring())
				if err != nil {
					return err
				}
				if len(items) != 2 || items[0].Count != 1 || items[1].Count != 1 {
					t.Fatalf("points %gm apart at latitude %g remained clustered: %+v", distance, latitude, items)
				}
				if _, err := repo.Pool.Exec(ctx, `UPDATE app.memories SET state='DRAFT' WHERE id=ANY($1::uuid[])`, ids); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestMapWireBudgetIncludesSignedTokensAndEveryVisibleMember(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, store, dir)
	_, err := store.Pool.Exec(ctx, `INSERT INTO app.memories(id,owner_id,access_category_id,state,title,approved_location,location_source)
        SELECT gen_random_uuid(),$1,c.id,'PUBLISHED','x',ST_SetSRID(ST_MakePoint(-170+(i%50)*6,-80+(i/50)*16),4326),'MANUAL'
        FROM app.access_categories c CROSS JOIN generate_series(0,499) i CROSS JOIN generate_series(1,2) duplicate
        WHERE c.owner_id=$1 AND c.is_private_system`, owner)
	if err != nil {
		t.Fatal(err)
	}
	err = scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		items, err := repo.MapMemories(ctx, owner, memory.Filter{Owner: "me", Query: strings.Repeat("x ", 249)},
			memory.Bounds{West: -180, East: 180, South: -90, North: 90}, 14, keyring())
		if err != nil {
			return err
		}
		total := 0
		for _, item := range items {
			total += item.Count
			if len(item.Previews) > 1 {
				t.Fatal("multiple initial covers")
			}
		}
		if total != 1000 {
			t.Fatalf("coarsening lost visible records: %d", total)
		}
		raw, err := json.Marshal(map[string]any{"items": items, "viewport_id": strings.Repeat("v", 100)})
		if err != nil {
			return err
		}
		if len(raw) > memory.MapBodyBudgetBytes {
			t.Fatalf("map body exceeded budget: %d", len(raw))
		}
		t.Logf("1000 members, %d map groups, %d UTF-8 bytes including tokens", len(items), len(raw))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
