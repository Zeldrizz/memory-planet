//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	uploadwire "memoryplanet/contracts/uploads"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/exports"
	"memoryplanet/memories/internal/imports"
	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/memories/internal/uploads"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

type archiveProofFixture struct {
	mu     sync.Mutex
	proofs map[string]wire.Proof
	pools  []*pgxpool.Pool
}

func (f *archiveProofFixture) set(w wire.Workflow, state string, closed bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.proofs[w.ID] = wire.Proof{Workflow: w, State: state, Closed: closed, ExpiresAt: time.Now().Add(10 * time.Minute)}
}

func (f *archiveProofFixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	for _, pool := range f.pools {
		var held int
		if err := pool.QueryRow(r.Context(), `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database()
            AND usename='mp_memories_runtime' AND xact_start IS NOT NULL`).Scan(&held); err != nil || held != 0 {
			http.Error(w, "SQL root held during workflow proof RPC", 500)
			return
		}
	}
	const prefix = "/internal/v1/workflows/"
	if r.Method != "GET" || !strings.HasPrefix(r.URL.Path, prefix) {
		http.NotFound(w, r)
		return
	}
	f.mu.Lock()
	proof, ok := f.proofs[strings.TrimPrefix(r.URL.Path, prefix)]
	f.mu.Unlock()
	if !ok || proof.OwnerID != r.URL.Query().Get("owner_id") {
		_ = servicehttp.JSON(w, 404, map[string]string{"code": "resource_not_found"})
		return
	}
	_ = servicehttp.JSON(w, 200, proof)
}

type archiveIdentityFixture struct{ directory *socialDirectory }

func (f archiveIdentityFixture) Status(ctx context.Context, id string) (identity.AccountStatus, error) {
	batch, err := f.directory.Statuses(ctx, []string{id})
	if err != nil {
		return identity.AccountStatus{}, err
	}
	if len(batch.Items) != 1 || batch.Items[0].ID != id {
		return identity.AccountStatus{}, fault.New("dependency_unavailable")
	}
	return batch.Items[0], nil
}

func archiveServices(t *testing.T, repository *postgres.RoutedArchives, directory *socialDirectory, nodes []testkit.SQLShardNode, epoch string) (exports.Service, imports.Service, *archiveProofFixture) {
	t.Helper()
	authority := &archiveProofFixture{proofs: map[string]wire.Proof{}, pools: routedObserverPools(t, nodes)}
	server := httptest.NewUnstartedServer(identitytls.Permit(authority, "memories"))
	var err error
	server.TLS, err = identitytls.Server(indexTLSFiles("archives"))
	if err != nil {
		t.Fatal(err)
	}
	server.StartTLS()
	t.Cleanup(server.Close)
	transport, err := identitytls.Client(indexTLSFiles("memories"), "archives")
	if err != nil {
		t.Fatal(err)
	}
	client := servicehttp.Client(transport)
	t.Cleanup(client.CloseIdleConnections)
	proof := exports.HTTPAuthority{RPC: servicehttp.RPC{HTTP: client, Endpoint: server.URL}}
	statuses := archiveIdentityFixture{directory: directory}
	return exports.Service{Repository: repository, Identity: statuses, Authority: proof, Epoch: epoch},
		imports.Service{Repository: repository, Files: repository, Identity: statuses, Authority: proof, Epoch: epoch}, authority
}

func archiveWorkflow(owner, kind, epoch string) wire.Workflow {
	return wire.Workflow{ID: uuid.NewString(), OwnerID: owner, Kind: kind, Generation: 1, OwnerGeneration: 1, RecoveryEpoch: epoch}
}

func nativeImportFile(w wire.Workflow, key string) wire.ImportFileRequest {
	fileKey := uuid.NewString()
	return wire.ImportFileRequest{ImportFileRef: wire.ImportFileRef{Workflow: w, ItemKey: key, FileKey: fileKey},
		File:        wire.ImportFileInput{Key: fileKey, Filename: "original.txt", MIME: "application/octet-stream", Bytes: 128, SHA256: strings.Repeat("a", 64)},
		DisplayName: "Original filename", Caption: "Original caption"}
}

func TestRoutedArchives(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_archives")
	prepareCommandOwners(t, f)
	_, router := memoryReadRouterWithLimit(t, f.source, 1, 1)
	directory := &socialDirectory{inner: commandAuthority(f), admins: f.admins}
	repository, err := postgres.NewRoutedArchives(router)
	if err != nil {
		t.Fatal(err)
	}
	commands, err := postgres.NewRoutedCommands(router, access.Service{Directory: directory, Relations: noCommandRelations{}}, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	exporter, importer, authority := archiveServices(t, repository, directory, f.source.Nodes, f.source.Epoch)
	ctx, db := t.Context(), f.admins[1]
	status := func(owner string) identity.AccountStatus { return commandAuthority(f).statuses[owner] }
	workflow := func(owner, kind string) wire.Workflow {
		w := archiveWorkflow(owner, kind, f.source.Epoch)
		state := "RUNNING"
		if kind == "IMPORT" {
			state = "APPLYING"
		}
		authority.set(w, state, false)
		return w
	}

	t.Run("owner_snapshot_is_immutable_and_pages_are_complete", func(t *testing.T) {
		for range 4 {
			if _, err := commands.CreateMemory(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "POST /api/v1/memories"), createInput("Extra export row")); err != nil {
				t.Fatal(err)
			}
		}
		w := workflow(f.b, "EXPORT")
		snapshot, err := exporter.Create(ctx, w)
		if err != nil || snapshot.Count != 27 || snapshot.At.IsZero() {
			t.Fatal(snapshot, err)
		}
		first, err := exporter.Page(ctx, wire.SnapshotQuery{Workflow: w})
		if err != nil || len(first.Items) != 25 || first.Next != 25 {
			t.Fatal(first.Next, len(first.Items), err)
		}
		second, err := exporter.Page(ctx, wire.SnapshotQuery{Workflow: w, After: first.Next})
		if err != nil || len(second.Items) != 2 || second.Next != 0 {
			t.Fatal(second.Next, len(second.Items), err)
		}
		title := "Edited after snapshot"
		id := first.Items[0].MemoryID
		if _, err = commands.PatchMemory(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "PATCH /api/v1/memories/"+id), id, memoryVersion(t, db, id), memory.Patch{Title: memory.Optional[string]{Set: true, Value: &title}}); err != nil {
			t.Fatal(err)
		}
		replay, err := exporter.Create(ctx, w)
		if err != nil || !snapshot.At.Equal(replay.At) || snapshot.Revision != replay.Revision {
			t.Fatal("snapshot changed on replay", replay, err)
		}
		again, err := exporter.Page(ctx, wire.SnapshotQuery{Workflow: w})
		if err != nil || string(again.Items[0].Item) != string(first.Items[0].Item) {
			t.Fatal("live edit changed sealed metadata", err)
		}
		included, err := exporter.Inclusion(ctx, wire.InclusionQuery{Workflow: w, MemoryID: id})
		if err != nil || !included.Allowed {
			t.Fatal(included, err)
		}
	})

	t.Run("same_primary_workflow_owner_cannot_be_substituted", func(t *testing.T) {
		w := workflow(f.actor, "EXPORT")
		if _, err := exporter.Create(ctx, w); err != nil {
			t.Fatal(err)
		}
		wrong := w
		wrong.OwnerID = f.a
		if out, err := repository.CreateExportSnapshot(ctx, wrong, status(f.a)); fault.Code(err) != "state_conflict" || out.ID != "" {
			t.Fatal("co-located owner reused another snapshot", out, err)
		}
		if out, err := repository.ExportSnapshotPage(ctx, wire.SnapshotQuery{Workflow: wrong}, status(f.a)); fault.Code(err) != "resource_not_found" || len(out.Items) != 0 {
			t.Fatal(out, err)
		}
		if out, err := repository.CloseExportSnapshot(ctx, wrong, status(f.a)); fault.Code(err) != "state_conflict" || out.Closed {
			t.Fatal(out, err)
		}
	})

	t.Run("close_before_create_is_a_negative_fence_for_both_workflow_kinds", func(t *testing.T) {
		for _, kind := range []string{"EXPORT", "IMPORT"} {
			w := workflow(f.b, kind)
			authority.set(w, "CANCELLED", true)
			if kind == "EXPORT" {
				out, err := exporter.Close(ctx, w)
				if err != nil || !out.Closed || !out.Complete {
					t.Fatal(out, err)
				}
				authority.set(w, "RUNNING", false)
				if out, err := exporter.Create(ctx, w); fault.Code(err) != "state_conflict" || out.ID != "" {
					t.Fatal("late create reopened a closed export", out, err)
				}
			} else {
				out, err := importer.Close(ctx, w)
				if err != nil || !out.Complete {
					t.Fatal(out, err)
				}
				authority.set(w, "APPLYING", false)
				if out, err := importer.Memory(ctx, wire.ImportMemoryRequest{Workflow: w, Key: uuid.NewString(), Content: json.RawMessage(`{"title":"Too late"}`)}); fault.Code(err) != "state_conflict" || out.MemoryID != "" {
					t.Fatal("late import reopened a closed workflow", out, err)
				}
			}
		}
	})

	t.Run("import_receipts_preserve_user_edits_and_never_resurrect_deleted_rows", func(t *testing.T) {
		w := workflow(f.b, "IMPORT")
		q := wire.ImportLibraryRequest{Workflow: w, Nodes: []wire.ImportNode{
			{Kind: "category", Key: uuid.NewString(), Name: "Imported category"},
			{Kind: "tag", Key: uuid.NewString(), Name: "Imported tag"},
			{Kind: "collection", Key: uuid.NewString(), Name: "Imported album"},
		}}
		mappings, err := importer.Library(ctx, q)
		if err != nil || len(mappings.Mappings) != 3 {
			t.Fatal(mappings, err)
		}
		tag := mappings.Mappings[1].ID
		request := wire.ImportMemoryRequest{Workflow: w, Key: uuid.NewString(), Content: json.RawMessage(`{"title":"Imported memory"}`), Tags: []string{q.Nodes[1].Key}, Collections: []string{q.Nodes[2].Key}}
		created, err := importer.Memory(ctx, request)
		if err != nil {
			t.Fatal(err)
		}
		var owner, state string
		var private bool
		if err = db.QueryRow(ctx, `SELECT m.owner_id::text,m.state,c.is_private_system FROM app.memories m JOIN app.access_categories c ON c.id=m.access_category_id WHERE m.id=$1`, created.MemoryID).Scan(&owner, &state, &private); err != nil || owner != f.b || state != "DRAFT" || !private {
			t.Fatal(owner, state, private, err)
		}
		if _, err = commands.UpdateLibrary(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "PATCH /api/v1/tags/"+tag), tag, 1, library.Tag, library.Input{Name: "User tag"}); err != nil {
			t.Fatal(err)
		}
		title := "User memory title"
		if _, err = commands.PatchMemory(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "PATCH /api/v1/memories/"+created.MemoryID), created.MemoryID, 1, memory.Patch{Title: memory.Optional[string]{Set: true, Value: &title}}); err != nil {
			t.Fatal(err)
		}
		if _, err = importer.Library(ctx, q); err != nil {
			t.Fatal(err)
		}
		repeated, err := importer.Memory(ctx, request)
		if err != nil || repeated != created {
			t.Fatal(repeated, err)
		}
		var saved string
		if err = db.QueryRow(ctx, `SELECT title FROM app.memories WHERE id=$1`, created.MemoryID).Scan(&saved); err != nil || saved != title {
			t.Fatal("retry overwrote a user edit", saved, err)
		}
		if _, err = commands.DeleteLibrary(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "DELETE /api/v1/tags/"+tag), tag, 2, library.Tag, ""); err != nil {
			t.Fatal(err)
		}
		if _, err = importer.Library(ctx, q); err != nil {
			t.Fatal(err)
		}
		var exists bool
		if err = db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.tags WHERE id=$1)`, tag).Scan(&exists); err != nil || exists {
			t.Fatal("deleted tag was recreated", err)
		}
		if _, err = commands.TransitionMemory(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "DELETE /api/v1/memories/"+created.MemoryID), created.MemoryID, memoryVersion(t, db, created.MemoryID), "trash"); err != nil {
			t.Fatal(err)
		}
		if out, err := importer.Memory(ctx, request); fault.Code(err) != "state_conflict" || out.MemoryID != "" {
			t.Fatal("deleted memory was recreated", out, err)
		}
	})

	t.Run("import_file_reuses_its_owner_slot_and_preserves_material_metadata", func(t *testing.T) {
		w := workflow(f.b, "IMPORT")
		request := wire.ImportMemoryRequest{Workflow: w, Key: uuid.NewString(), Content: json.RawMessage(`{"title":"Memory with a file"}`)}
		created, err := importer.Memory(ctx, request)
		if err != nil {
			t.Fatal(err)
		}
		file := nativeImportFile(w, request.Key)
		first, err := importer.File(ctx, file)
		if err != nil || first.Fence.OwnerID != f.b || first.Fence.MemoryID != created.MemoryID {
			t.Fatal(first, err)
		}
		uploadRepository, err := postgres.NewRoutedUploads(router, directory)
		if err != nil {
			t.Fatal(err)
		}
		port, err := uploadRepository.ForOwner(f.b)
		if err != nil {
			t.Fatal(err)
		}
		coordinator := uploads.Coordinator{Repository: port, Media: mediaPreparation(func(_ context.Context, input uploadwire.Preparation) (uploadwire.Prepared, error) {
			return uploadwire.Prepared{Fence: input.Fence, RequestHash: input.RequestHash}, nil
		})}
		if err = coordinator.Once(ctx, first.Fence.UploadID); err != nil {
			t.Fatal(err)
		}
		caption := "User caption"
		if _, err = commands.UpdateMedia(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "PATCH /api/v1/media/"+first.Fence.AssetID), first.Fence.AssetID, materialVersion(t, db, first.Fence.AssetID), &caption, nil); err != nil {
			t.Fatal(err)
		}
		again, err := importer.File(ctx, file)
		if err != nil || again.Fence != first.Fence {
			t.Fatal(again, err)
		}
		var saved string
		if err = db.QueryRow(ctx, `SELECT caption FROM app.attachment_slots WHERE id=$1`, first.Fence.AssetID).Scan(&saved); err != nil || saved != caption {
			t.Fatal("import reset material metadata", saved, err)
		}
		changed := file
		changed.Caption = "Altered source"
		if _, err = importer.File(ctx, changed); fault.Code(err) != "idempotency_conflict" {
			t.Fatal("same source key accepted different metadata", err)
		}
	})

	t.Run("failed_import_batch_returns_no_partial_mapping_and_rolls_back", func(t *testing.T) {
		w := workflow(f.b, "IMPORT")
		q := wire.ImportLibraryRequest{Workflow: w, Nodes: []wire.ImportNode{{Kind: "tag", Key: uuid.NewString(), Name: "Atomic tag"}, {Kind: "collection", Key: uuid.NewString(), Name: "Atomic album"}}}
		if _, err := db.Exec(ctx, `CREATE FUNCTION app.fixture_archive_receipt() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN
            IF NEW.kind='collection' THEN RAISE EXCEPTION 'fixture receipt unavailable' USING ERRCODE='40001';END IF;RETURN NEW;END;$$;
            CREATE TRIGGER fixture_archive_receipt BEFORE INSERT ON app.import_library_receipts FOR EACH ROW EXECUTE FUNCTION app.fixture_archive_receipt()`); err != nil {
			t.Fatal(err)
		}
		out, err := importer.Library(ctx, q)
		if _, dropErr := db.Exec(ctx, `DROP TRIGGER fixture_archive_receipt ON app.import_library_receipts;DROP FUNCTION app.fixture_archive_receipt()`); dropErr != nil {
			t.Fatal(dropErr)
		}
		if fault.Code(err) != "dependency_unavailable" || len(out.Mappings) != 0 {
			t.Fatal("failed batch exposed a partial result", out, err)
		}
		var rows int
		if err = db.QueryRow(ctx, `SELECT count(*) FROM app.import_library_receipts WHERE workflow_id=$1`, w.ID).Scan(&rows); err != nil || rows != 0 {
			t.Fatal("partial batch survived", rows, err)
		}
		if _, err = importer.Library(ctx, q); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("corrupt_snapshot_item_discards_the_entire_page", func(t *testing.T) {
		w := workflow(f.actor, "EXPORT")
		if _, err := exporter.Create(ctx, w); err != nil {
			t.Fatal(err)
		}
		var originalID string
		var originalItem []byte
		if err := f.admins[0].QueryRow(ctx, `SELECT memory_id::text,item FROM app.export_snapshot_items WHERE snapshot_id=$1 AND ordinal=2`, w.ID).Scan(&originalID, &originalItem); err != nil {
			t.Fatal(err)
		}
		if _, err := f.admins[0].Exec(ctx, `UPDATE app.export_snapshot_items SET memory_id=$2::uuid,item=jsonb_set(item,'{key}',to_jsonb($2::uuid::text)) WHERE snapshot_id=$1 AND ordinal=2`, w.ID, f.records[f.a][0]); err != nil {
			t.Fatal(err)
		}
		if out, err := exporter.Page(ctx, wire.SnapshotQuery{Workflow: w}); fault.Code(err) != "dependency_unavailable" || len(out.Items) != 0 || out.Next != 0 {
			t.Fatal("page leaked a co-located owner's row", out, err)
		}
		if _, err := f.admins[0].Exec(ctx, `UPDATE app.export_snapshot_items SET memory_id=$2,item=$3 WHERE snapshot_id=$1 AND ordinal=2`, w.ID, originalID, originalItem); err != nil {
			t.Fatal(err)
		}
		if out, err := exporter.Page(ctx, wire.SnapshotQuery{Workflow: w}); err != nil || len(out.Items) == 0 {
			t.Fatal(out, err)
		}
	})

	t.Run("required_revision_and_legacy_album_graph_fail_closed", func(t *testing.T) {
		w := workflow(f.b, "EXPORT")
		var revision int64
		if err := db.QueryRow(ctx, `SELECT spatial_revision FROM app.owner_revisions WHERE owner_id=$1`, f.b).Scan(&revision); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `DELETE FROM app.owner_revisions WHERE owner_id=$1`, f.b); err != nil {
			t.Fatal(err)
		}
		if out, err := exporter.Create(ctx, w); fault.Code(err) != "dependency_unavailable" || out.ID != "" {
			t.Fatal("missing owner revision became a valid snapshot", out, err)
		}
		if _, err := db.Exec(ctx, `INSERT INTO app.owner_revisions(owner_id,spatial_revision) VALUES($1,$2)`, f.b, revision); err != nil {
			t.Fatal(err)
		}
		foreign := uuid.NewString()
		if _, err := db.Exec(ctx, `INSERT INTO app.collections(id,owner_id,title) VALUES($1,$2,'Historical album')`, foreign, f.a); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `INSERT INTO app.collection_memories(collection_id,memory_id,owner_id,position) VALUES($1,$2,$3,1)`, foreign, f.records[f.b][0], f.b); err != nil {
			t.Fatal(err)
		}
		if out, err := exporter.Create(ctx, w); fault.Code(err) != "dependency_unavailable" || out.ID != "" {
			t.Fatal("foreign album edge was silently omitted", out, err)
		}
		if _, err := db.Exec(ctx, `DELETE FROM app.collection_memories WHERE collection_id=$1`, foreign); err != nil {
			t.Fatal(err)
		}
		if _, err := exporter.Create(ctx, w); err != nil {
			t.Fatal("same request did not recover", err)
		}
	})

	t.Run("close_drains_metadata_in_bounded_batches_and_blocks_recreation", func(t *testing.T) {
		if _, err := db.Exec(ctx, `INSERT INTO app.memories(owner_id,access_category_id,title,state,created_by)
            SELECT $1,$2,'Bulk export row '||i,'DRAFT',$1 FROM generate_series(1,125) i`, f.b, f.categories[f.b]); err != nil {
			t.Fatal(err)
		}
		w := workflow(f.b, "EXPORT")
		if _, err := exporter.Create(ctx, w); err != nil {
			t.Fatal(err)
		}
		authority.set(w, "CANCELLED", true)
		first, err := exporter.Close(ctx, w)
		if err != nil || !first.Closed || first.Complete {
			t.Fatal(first, err)
		}
		second, err := exporter.Close(ctx, w)
		if err != nil || !second.Complete {
			t.Fatal(second, err)
		}
		authority.set(w, "RUNNING", false)
		if _, err = exporter.Create(ctx, w); fault.Code(err) != "state_conflict" {
			t.Fatal("late retry recreated private metadata", err)
		}
	})

	t.Run("fresh_authority_deadlines_and_local_tombstone_are_not_bypassed", func(t *testing.T) {
		w := workflow(f.b, "EXPORT")
		directory.fail = f.b
		out, err := exporter.Create(ctx, w)
		directory.fail = ""
		if fault.Code(err) != "dependency_unavailable" || out.ID != "" {
			t.Fatal(out, err)
		}
		cancelled, stop := context.WithCancel(ctx)
		stop()
		if out, err := exporter.Create(cancelled, w); fault.Code(err) != "dependency_unavailable" || out.ID != "" {
			t.Fatal(out, err)
		}
		route, _ := f.catalog.Owner(f.b)
		if _, err := db.Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		if out, err := exporter.Create(ctx, w); fault.Code(err) != "dependency_unavailable" || out.ID != "" {
			t.Fatal(out, err)
		}
		if _, err := db.Exec(ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		hidden := workflow(f.hidden, "EXPORT")
		if _, err := f.admins[0].Exec(ctx, `UPDATE app.subjects SET state='DELETED',generation=2,version=2,tombstoned=true WHERE id=$1`, f.hidden); err != nil {
			t.Fatal(err)
		}
		if out, err := exporter.Create(ctx, hidden); fault.Code(err) != "resource_not_found" || out.ID != "" {
			t.Fatal("older Identity status revived a tombstone", out, err)
		}
		authority.set(hidden, "CANCELLED", true)
		if out, err := exporter.Close(ctx, hidden); err != nil || !out.Complete {
			t.Fatal("cleanup after deletion was blocked", out, err)
		}
	})

	exported := workflow(f.b, "EXPORT")
	if _, err = exporter.Create(ctx, exported); err != nil {
		t.Fatal(err)
	}
	imported := workflow(f.b, "IMPORT")
	raw, _ := json.Marshal(exported)
	other, _ := json.Marshal(imported)
	if _, err = db.Exec(ctx, `CREATE TABLE app.archive_fixture(exported jsonb NOT NULL,imported jsonb NOT NULL,memory_id uuid NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(ctx, `INSERT INTO app.archive_fixture VALUES($1,$2,$3)`, raw, other, f.records[f.b][0]); err != nil {
		t.Fatal(err)
	}
}

func TestArchivesWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_memories_archives")
	_, router := memoryReadRouterWithLimit(t, fixture, 1, 1)
	db, err := pgx.Connect(t.Context(), fixture.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	owner := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	status := identity.AccountStatus{ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true, Handle: "healthy_archives", DisplayName: "Healthy owner", Avatar: "planet-sage"}
	directory := &socialDirectory{inner: &commandDirectory{statuses: map[string]identity.AccountStatus{owner: status}}, admins: []*pgx.Conn{db}}
	repository, err := postgres.NewRoutedArchives(router)
	if err != nil {
		t.Fatal(err)
	}
	exporter, importer, authority := archiveServices(t, repository, directory, fixture.Nodes[1:], fixture.Epoch)
	var raw, other []byte
	var memoryID string
	if err = db.QueryRow(t.Context(), `SELECT exported,imported,memory_id::text FROM app.archive_fixture`).Scan(&raw, &other, &memoryID); err != nil {
		t.Fatal(err)
	}
	var exported, imported wire.Workflow
	if err = json.Unmarshal(raw, &exported); err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(other, &imported); err != nil {
		t.Fatal(err)
	}
	authority.set(exported, "RUNNING", false)
	authority.set(imported, "APPLYING", false)
	started := time.Now()
	if _, err = exporter.Create(t.Context(), exported); err != nil {
		t.Fatal(err)
	}
	if _, err = exporter.Page(t.Context(), wire.SnapshotQuery{Workflow: exported}); err != nil {
		t.Fatal(err)
	}
	if out, err := exporter.Inclusion(t.Context(), wire.InclusionQuery{Workflow: exported, MemoryID: memoryID}); err != nil || !out.Allowed {
		t.Fatal(out, err)
	}
	key := uuid.NewString()
	if _, err = importer.Library(t.Context(), wire.ImportLibraryRequest{Workflow: imported, Nodes: []wire.ImportNode{{Kind: "tag", Key: key, Name: "Healthy tag"}}}); err != nil {
		t.Fatal(err)
	}
	request := wire.ImportMemoryRequest{Workflow: imported, Key: uuid.NewString(), Content: json.RawMessage(`{"title":"Healthy import"}`), Tags: []string{key}}
	if _, err = importer.Memory(t.Context(), request); err != nil {
		t.Fatal(err)
	}
	if _, err = importer.File(t.Context(), nativeImportFile(imported, request.Key)); err != nil {
		t.Fatal(err)
	}
	authority.set(imported, "CANCELLED", true)
	if _, err = importer.Close(t.Context(), imported); err != nil {
		t.Fatal(err)
	}
	authority.set(exported, "CANCELLED", true)
	for {
		out, err := exporter.Close(t.Context(), exported)
		if err != nil {
			t.Fatal(err)
		}
		if out.Complete {
			break
		}
	}
	t.Logf("Healthy B completed all eight archive persistence operations with A physically paused in %s", time.Since(started))
}
