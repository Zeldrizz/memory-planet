//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/mapread"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/memories/internal/transport"
	"memoryplanet/platform/delegation"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

// Identity authorization is controlled here. TLS, HTTP handlers, fresh status
// selection, physical SQL routing, commands, receipts and cursor checks are real.
type requestHTTPAuthority struct{ access.Directory }

func (a requestHTTPAuthority) Authorize(_ context.Context, token string, _ *tls.ConnectionState, scope string) (delegation.Claims, error) {
	var claims delegation.Claims
	id, err := uuid.Parse(token)
	if err != nil || id == uuid.Nil || token != id.String() || scope != "memory:user-command" {
		return claims, fault.New("authentication_required")
	}
	claims.Subject = token
	return claims, nil
}
func (a requestHTTPAuthority) LookupHandle(context.Context, string) (identity.ProfileCard, error) {
	return identity.ProfileCard{}, fault.New("resource_not_found")
}

func routedRequestHTTP(t *testing.T, router *shards.Router, directory access.Directory, configure ...func(*transport.Server)) *httptest.Server {
	t.Helper()
	reads, err := postgres.NewRoutedReads(router)
	if err != nil {
		t.Fatal(err)
	}
	root, err := postgres.NewRoutedRepository(router, directory, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	authority := access.Service{Directory: directory, Relations: reads}
	server := transport.Server{
		Authority: requestHTTPAuthority{Directory: directory}, Access: authority,
		Keys:  transport.Keys{Cursor: memoryReadKeys(), Journal: memoryReadKeys()},
		Ready: router.CheckOpen, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Within: func(ctx context.Context, scope transport.RequestScope, fn func(transport.Repository) error) error {
			repo, err := root.Request(scope.Snapshot, scope.Owner, scope.Candidates)
			if err != nil {
				return err
			}
			return fn(repo)
		},
		Map: mapread.Service{Access: authority, Keys: memoryReadKeys(), Within: func(ctx context.Context, snapshot access.Snapshot, owners []string, fn func(mapread.Repository) error) error {
			repo, err := reads.MapRequest(snapshot, owners)
			if err != nil {
				return err
			}
			return fn(repo)
		}},
	}
	for _, apply := range configure {
		apply(&server)
	}
	tlsConfig, err := identitytls.Server(indexTLSFiles("memories"))
	if err != nil {
		t.Fatal(err)
	}
	api := httptest.NewUnstartedServer(server.Handler())
	api.TLS = tlsConfig
	api.StartTLS()
	t.Cleanup(api.Close)
	return api
}

func requestHTTPClient(t *testing.T, workload string) *http.Client {
	t.Helper()
	config, err := identitytls.Client(indexTLSFiles(workload), "memories")
	if err != nil {
		t.Fatal(err)
	}
	client := servicehttp.Client(config)
	t.Cleanup(client.CloseIdleConnections)
	return client
}

type requestHTTPResponse struct {
	status  int
	body    []byte
	headers http.Header
}

func publicMemoryHTTP(t *testing.T, client *http.Client, api, actor, method, path string, body any, headers http.Header) requestHTTPResponse {
	t.Helper()
	var input io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		input = bytes.NewReader(raw)
	}
	r, err := http.NewRequestWithContext(t.Context(), method, api+"/internal/v1/public"+path, input)
	if err != nil {
		t.Fatal(err)
	}
	r.Header = headers.Clone()
	if r.Header == nil {
		r.Header = make(http.Header)
	}
	r.Header.Set("Authorization", "Bearer "+actor)
	if body != nil {
		r.Header.Set("Content-Type", "application/json")
	}
	response, err := client.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	return requestHTTPResponse{status: response.StatusCode, body: raw, headers: response.Header}
}

func TestRoutedPublicHTTPRequests(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_http")
	prepareCommandOwners(t, f)
	_, router := memoryReadRouterWithLimit(t, f.source, 1, 1)
	directory := &socialDirectory{inner: commandAuthority(f), admins: f.admins}
	api := routedRequestHTTP(t, router, directory)
	client := requestHTTPClient(t, "web-bff")
	keys := http.Header{"Idempotency-Key": []string{uuid.NewString()}}
	read := func(actor, path string) requestHTTPResponse {
		return publicMemoryHTTP(t, client, api.URL, actor, "GET", path, nil, nil)
	}

	t.Run("detail_uses_owner_hint_and_never_uses_a_co_located_wrong_owner", func(t *testing.T) {
		id := f.records[f.b][0]
		response := read(f.actor, "/api/v1/memories/"+id+"?owner_id="+f.b)
		var record memory.Record
		if json.Unmarshal(response.body, &record) != nil || response.status != 200 || record.OwnerID != f.b {
			t.Fatal(response.status, string(response.body))
		}
		for _, hint := range []string{"", "?owner_id=" + f.a} {
			denied := read(f.actor, "/api/v1/memories/"+id+hint)
			if denied.status != 404 {
				t.Fatal("wrong owner found a foreign resource", denied.status, string(denied.body))
			}
		}
		coLocated := read(f.actor, "/api/v1/memories/"+f.records[f.actor][0]+"?owner_id="+f.a)
		if coLocated.status != 404 {
			t.Fatal("co-located owner bypassed the row predicate", coLocated.status, string(coLocated.body))
		}
	})

	t.Run("create_replay_update_and_read_use_the_same_owner_scope", func(t *testing.T) {
		input := createInput("Real HTTP command")
		created := publicMemoryHTTP(t, client, api.URL, f.b, "POST", "/api/v1/memories", input, keys)
		var record memory.Record
		if json.Unmarshal(created.body, &record) != nil || created.status != 201 || record.OwnerID != f.b || record.ID == "" {
			t.Fatal(created.status, string(created.body))
		}
		location := created.headers.Get("Location")
		if want := "/api/v1/memories/" + record.ID + "?owner_id=" + f.b; location != want {
			t.Fatalf("Location %q, want %q", location, want)
		}
		replay := publicMemoryHTTP(t, client, api.URL, f.b, "POST", "/api/v1/memories", input, keys)
		var repeated memory.Record
		if json.Unmarshal(replay.body, &repeated) != nil || replay.status != 201 || repeated.ID != record.ID ||
			replay.headers.Get("Location") != location {
			t.Fatal("public replay changed resource", replay.status, string(replay.body))
		}
		updated := publicMemoryHTTP(t, client, api.URL, f.b, "PATCH", "/api/v1/memories/"+record.ID, map[string]string{"title": "Changed through HTTP"}, http.Header{"Idempotency-Key": []string{uuid.NewString()}, "If-Match": []string{created.headers.Get("ETag")}})
		if updated.status != 200 {
			t.Fatal(updated.status, string(updated.body))
		}
		if out := read(f.b, "/api/v1/memories/"+record.ID); out.status != 200 || !bytes.Contains(out.body, []byte("Changed through HTTP")) {
			t.Fatal(out.status, string(out.body))
		}
	})

	t.Run("one_author_map_and_both_cluster_routes_keep_identical_owner_binding", func(t *testing.T) {
		directory.fail = f.a
		defer func() { directory.fail = "" }()
		list := read(f.actor, "/api/v1/memories?owner=friends&author_id="+f.b+"&limit=100")
		var page memory.Page
		if json.Unmarshal(list.body, &page) != nil || list.status != 200 || len(page.Items) != 23 {
			t.Fatal(list.status, string(list.body))
		}
		response := read(f.actor, "/api/v1/map/memories?owner=friends&author_id="+f.b+"&west=69&east=70&south=41&north=42&zoom=7")
		var mapped struct {
			Items []memory.MapItem `json:"items"`
		}
		if json.Unmarshal(response.body, &mapped) != nil || response.status != 200 || len(mapped.Items) != 1 || mapped.Items[0].Count != 23 {
			t.Fatal(response.status, string(response.body))
		}
		for _, route := range []string{"expand", "previews"} {
			out := publicMemoryHTTP(t, client, api.URL, f.actor, "POST", "/api/v1/map/clusters/"+route, map[string]any{"cluster_token": mapped.Items[0].Token, "limit": 100}, nil)
			if out.status != 200 {
				t.Fatal("map and expansion selected different owners", route, out.status, string(out.body))
			}
			if route == "expand" {
				if json.Unmarshal(out.body, &page) != nil || len(page.Items) != 23 {
					t.Fatal(string(out.body))
				}
			}
		}
		if out := read(f.actor, "/api/v1/memories"); out.status != 503 {
			t.Fatal("aggregate dropped required unavailable owner", out.status, string(out.body))
		}
	})

	t.Run("filtered_Cyrillic_page_reports_only_located_drafts", func(t *testing.T) {
		ctx := t.Context()
		tag, album := uuid.NewString(), uuid.NewString()
		db := f.admins[0]
		owner := f.actor
		for _, fixture := range []struct {
			statement string
			id        string
		}{
			{`INSERT INTO app.tags(id,owner_id,name,normalized_name) VALUES($1,$2,'Поездка','поездка')`, tag},
			{`INSERT INTO app.collections(id,owner_id,title) VALUES($1,$2,'Поездка')`, album},
		} {
			if _, err := db.Exec(ctx, fixture.statement, fixture.id, owner); err != nil {
				t.Fatal(err)
			}
		}

		// All rows share a timestamp. The largest ID lacks coordinates and would
		// displace a valid result on the first page if has_location=true were ignored.
		ids := make([]string, 52)
		for index := range ids {
			ids[index] = uuid.NewString()
		}
		slices.Sort(ids)
		slices.Reverse(ids)
		withoutLocation := ids[0]
		if _, err := db.Exec(ctx, `
			WITH inserted AS (
				INSERT INTO app.memories(
					id, owner_id, created_by, access_category_id, title, body_markdown,
					capture_local, place_label, approved_location, location_source, created_at
				)
				SELECT id, $2, $2, $3, repeat('Я', 200), 'Поездка ' || repeat('я', 1000),
					timestamp '2026-01-01 12:00', repeat('Я', 500),
					CASE WHEN ordinal > 1 THEN ST_SetSRID(ST_Point(69.25, 41.31), 4326) END,
					CASE WHEN ordinal > 1 THEN 'MANUAL' END, timestamptz '2026-01-01 12:00Z'
				FROM unnest($1::uuid[]) WITH ORDINALITY AS seed(id, ordinal)
				RETURNING owner_id, id
			), tagged AS (
				INSERT INTO app.memory_tags(owner_id, memory_id, tag_id)
				SELECT owner_id, id, $4 FROM inserted
			), collected AS (
				INSERT INTO app.collection_memories(owner_id, memory_id, collection_id, position)
				SELECT owner_id, id, $5, row_number() OVER (ORDER BY id) FROM inserted
			)
			INSERT INTO app.attachment_slots(
				id, owner_id, memory_id, state, kind, display_name, position, memory_generation, owner_generation
			)
			SELECT gen_random_uuid(), owner_id, id, 'AWAITING_UPLOAD', 'IMAGE', 'Фотография', 0, 1, 1 FROM inserted
		`, ids, owner, f.categories[owner], tag, album); err != nil {
			t.Fatal(err)
		}

		query := url.Values{
			"owner": {"me"}, "author_id": {owner}, "state": {"draft"},
			"tag_id": {tag}, "collection_id": {album}, "category_id": {f.categories[owner]},
			"q": {"Поездка"}, "date_from": {"2026-01-01"}, "date_to": {"2026-01-02"},
			"has_location": {"true"}, "media_kind": {"IMAGE"}, "limit": {"50"},
		}
		getPage := func(wantIDs []string) memory.Page {
			t.Helper()
			response := read(owner, "/api/v1/memories?"+query.Encode())
			var page memory.Page
			if err := json.Unmarshal(response.body, &page); err != nil || response.status != 200 {
				t.Fatal("filter request failed", response.status, err)
			}
			if len(response.body) > memory.ListBodyBudgetBytes || len(page.Items) != len(wantIDs) {
				t.Fatalf("page has %d bytes and %d rows, expected %d rows", len(response.body), len(page.Items), len(wantIDs))
			}
			for index, item := range page.Items {
				if item.ID != wantIDs[index] || (item.Location != nil) != (item.ID != withoutLocation) ||
					item.Title != strings.Repeat("Я", 200) || utf8.RuneCountInString(item.BodyExcerpt) != 280 {
					t.Fatalf("unexpected summary at row %d", index)
				}
			}
			t.Logf("HTTP page: %d rows, %d bytes", len(page.Items), len(response.body))
			return page
		}

		first := getPage(ids[1:51])
		if first.NextCursor == "" {
			t.Fatal("full page lost its continuation")
		}
		query.Set("cursor", first.NextCursor)
		if last := getPage(ids[51:]); last.NextCursor != "" {
			t.Fatal("cursor continued past the last match")
		}
		query.Set("has_location", "false")
		if out := read(owner, "/api/v1/memories?"+query.Encode()); out.status != 400 {
			t.Fatal("cursor from the located-only filter was accepted for another filter", out.status)
		}
		query.Del("cursor")
		getPage(ids[:1])
	})

	t.Run("legacy_lookup_resolves_one_directory_bucket_and_preserves_access", func(t *testing.T) {
		index, err := postgres.NewResourceOwners(router)
		if err != nil {
			t.Fatal(err)
		}
		legacy := routedRequestHTTP(t, router, directory, func(s *transport.Server) { s.LegacyOwners = index })
		var id string
		for _, candidate := range f.records[f.b] {
			route, err := router.Catalog().Owner(candidate)
			if err != nil {
				t.Fatal(err)
			}
			if route.ShardID == "shard-a" {
				id = candidate
				break
			}
		}
		if id == "" {
			t.Fatal("no legacy UUID on the other directory shard")
		}
		if _, err := f.admins[0].Exec(t.Context(), `INSERT INTO app.resource_owners(kind,resource_id,owner_id)
			VALUES('memory',$1,$2)`, id, f.b); err != nil {
			t.Fatal(err)
		}
		get := func(actor, suffix string) requestHTTPResponse {
			return publicMemoryHTTP(t, client, legacy.URL, actor, "GET", "/api/v1/memories/"+id+suffix, nil, nil)
		}
		out := get(f.actor, "")
		var record memory.Record
		if err := json.Unmarshal(out.body, &record); err != nil || out.status != 200 || record.OwnerID != f.b {
			t.Fatal("old shared link did not select the owner", out.status, err)
		}
		if wrong := get(f.actor, "?owner_id="+f.a); wrong.status != 404 {
			t.Fatal("explicit wrong owner unexpectedly fell back", wrong.status)
		}
		if denied := get(f.hidden, ""); denied.status != 404 {
			t.Fatal("directory bypassed resource permissions", denied.status)
		}
	})

	t.Run("reference_work_is_durable_and_removal_wins_redelivery", func(t *testing.T) {
		index, err := postgres.NewResourceOwners(router)
		if err != nil {
			t.Fatal(err)
		}
		created := publicMemoryHTTP(t, client, api.URL, f.b, "POST", "/api/v1/memories", createInput("Directory job"),
			http.Header{"Idempotency-Key": []string{uuid.NewString()}})
		var record memory.Record
		if err := json.Unmarshal(created.body, &record); err != nil || created.status != 201 {
			t.Fatal("create did not commit", created.status, err)
		}
		checkOwner := func(want string) {
			t.Helper()
			owner, err := index.Lookup(t.Context(), "memory", record.ID)
			if err != nil || owner != want {
				t.Fatal("directory differs", owner, want, err)
			}
		}
		drain := func() {
			t.Helper()
			for range 10 {
				found, err := index.Once(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				if !found {
					return
				}
			}
			t.Fatal("test work did not finish")
		}
		drain()
		checkOwner(f.b)
		if _, err := f.admins[1].Exec(t.Context(), `UPDATE app.memories SET state='PURGING' WHERE id=$1`, record.ID); err != nil {
			t.Fatal(err)
		}
		drain()
		checkOwner("")
		if _, err := f.admins[1].Exec(t.Context(), `INSERT INTO app.resource_owner_work(kind,resource_id,owner_id,removed)
			VALUES('memory',$1,$2,false)`, record.ID, f.b); err != nil {
			t.Fatal(err)
		}
		drain()
		checkOwner("")
	})

	t.Run("historical_public_receipt_reuses_result_without_admitting_a_second_command", func(t *testing.T) {
		id, key := f.records[f.b][0], uuid.NewString()
		input := createInput("Already committed before migration")
		hash := historicalFrameHash(t, input, "")
		keyHash := sha256.Sum256([]byte(key))
		if _, err := f.admins[0].Exec(t.Context(), `INSERT INTO app.legacy_command_receipts
			(actor_id,route_scope,key_hash,request_hash,target_id,resource_id,result_status,replayable)
			VALUES ($1,'POST /api/v1/memories',$2,$3,$4,$5,201,true)`, f.actor, keyHash[:], hash[:], f.b, id); err != nil {
			t.Fatal(err)
		}
		create := func(path string, body any) requestHTTPResponse {
			return publicMemoryHTTP(t, client, api.URL, f.actor, "POST", path, body,
				http.Header{"Idempotency-Key": []string{key}})
		}
		replayed := create("/api/v1/memories?owner_id="+f.b, input)
		var record memory.Record
		if err := json.Unmarshal(replayed.body, &record); err != nil || replayed.status != 201 || record.ID != id ||
			replayed.headers.Get("Location") != "/api/v1/memories/"+id+"?owner_id="+f.b {
			t.Fatal("historical result was lost", replayed.status, string(replayed.body), err)
		}
		if changed := create("/api/v1/memories?owner_id="+f.b, createInput("Conflicting body")); changed.status != 409 {
			t.Fatal("a different body reused the historical key", changed.status)
		}
		if wrong := create("/api/v1/memories?owner_id="+f.a, input); wrong.status != 409 {
			t.Fatal("another owner reused the historical key", wrong.status)
		}
		var duplicates int
		err := f.admins[0].QueryRow(t.Context(), `SELECT count(*) FROM app.owner_commands
			WHERE actor_id=$1 AND key_hash=$2`, f.actor, keyHash[:]).Scan(&duplicates)
		if err != nil || duplicates != 0 {
			t.Fatal("historical operation entered new workflow", duplicates, err)
		}
	})

	t.Run("historical_cancel_does_not_depend_on_the_deleted_relationship", func(t *testing.T) {
		id, key := uuid.NewString(), uuid.NewString()
		path := "/api/v1/friend-requests/" + id
		version := `"friendship:` + id + `:1"`
		hash := historicalFrameHash(t, false, version)
		keyHash := sha256.Sum256([]byte(key))
		if _, err := f.admins[0].Exec(t.Context(), `INSERT INTO app.legacy_command_receipts
			(actor_id,route_scope,key_hash,request_hash,target_id,resource_id,result_status,replayable)
			VALUES ($1,$2,$3,$4,$1,$5,204,true)`, f.actor, "DELETE "+path, keyHash[:], hash[:], id); err != nil {
			t.Fatal(err)
		}
		out := publicMemoryHTTP(t, client, api.URL, f.actor, "DELETE", path, nil,
			http.Header{"Idempotency-Key": []string{key}, "If-Match": []string{version}})
		if out.status != 204 {
			t.Fatal("historical cancellation was lost", out.status, string(out.body))
		}
	})

	t.Run("public_routes_reject_another_mtls_workload", func(t *testing.T) {
		out := publicMemoryHTTP(t, requestHTTPClient(t, "media"), api.URL, f.b, "GET", "/api/v1/memories/"+f.records[f.b][0], nil, nil)
		if out.status != 403 {
			t.Fatal(out.status, string(out.body))
		}
	})
}

func TestPublicHTTPWithUnrelatedPausedPrimary(t *testing.T) {
	f := testkit.SQLShards(t, "mp_memories_http")
	_, router := memoryReadRouterWithLimit(t, f, 1, 1)
	owner := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	directory := &commandDirectory{statuses: map[string]identity.AccountStatus{owner: {ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true, Handle: "read_" + owner[:8], DisplayName: "Healthy HTTP owner", Avatar: "planet-sage"}}}
	api := routedRequestHTTP(t, router, directory, func(server *transport.Server) {
		server.Logger = slog.New(slog.NewJSONHandler(t.Output(), nil))
	})
	client := requestHTTPClient(t, "web-bff")
	started := time.Now()
	out := publicMemoryHTTP(t, client, api.URL, owner, "POST", "/api/v1/memories", createInput("Healthy B over HTTP"), http.Header{"Idempotency-Key": []string{uuid.NewString()}})
	var record memory.Record
	if json.Unmarshal(out.body, &record) != nil || out.status != 201 || record.OwnerID != owner {
		t.Fatal(out.status, string(out.body))
	}
	out = publicMemoryHTTP(t, client, api.URL, owner, "GET", "/api/v1/memories/"+record.ID, nil, nil)
	if out.status != 200 {
		t.Fatal(out.status, string(out.body))
	}
	t.Logf("Real mTLS public HTTP created and read healthy B data with A physically paused in %s", time.Since(started))
}

func historicalFrameHash(t *testing.T, body any, version string) [32]byte {
	t.Helper()
	raw, err := json.Marshal(struct {
		Body    any    `json:"body"`
		Version string `json:"version"`
	}{body, version})
	if err != nil {
		t.Fatal(err)
	}
	return sha256.Sum256(raw)
}
