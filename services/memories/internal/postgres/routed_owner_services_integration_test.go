//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	auditwire "memoryplanet/contracts/audit"
	wire "memoryplanet/contracts/discovery"
	identity "memoryplanet/contracts/identity"
	storagewire "memoryplanet/contracts/storage"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/memories/internal/provisioning"
	"memoryplanet/memories/internal/transport"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

var (
	_ transport.ProjectionSource = (*postgres.RoutedProjections)(nil)
	_ transport.StorageLifecycle = (*postgres.RoutedOwnerServices)(nil)
	_ transport.AuditQueries     = (*postgres.RoutedOwnerServices)(nil)
	_ transport.LookupLimiter    = (*postgres.RoutedOwnerServices)(nil)
)

type substitutedOwnerStatus struct {
	owner     string
	directory *socialDirectory
}

func (s substitutedOwnerStatus) Status(ctx context.Context, _ string) (identity.AccountStatus, error) {
	return (archiveIdentityFixture{directory: s.directory}).Status(ctx, s.owner)
}

func ownerServiceRPC(t *testing.T, server *httptest.Server, role string) servicehttp.RPC {
	t.Helper()
	tls, err := identitytls.Client(indexTLSFiles(role), "memories")
	if err != nil {
		t.Fatal(err)
	}
	client := servicehttp.Client(tls)
	t.Cleanup(client.CloseIdleConnections)
	return servicehttp.RPC{HTTP: client, Endpoint: server.URL}
}

func TestRoutedOwnerServices(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_owner_services")
	prepareCommandOwners(t, f)
	_, router := memoryReadRouterWithLimit(t, f.source, 1, 1)
	directory := &socialDirectory{inner: commandAuthority(f), admins: f.admins}
	owner, err := postgres.NewRoutedOwnerServices(router, directory)
	if err != nil {
		t.Fatal(err)
	}
	projection, err := postgres.NewRoutedProjections(router)
	if err != nil {
		t.Fatal(err)
	}
	commands, err := postgres.NewRoutedCommands(router, access.Service{Directory: directory, Relations: noCommandRelations{}}, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	ctx, db := t.Context(), f.admins[1]
	status := func(id string) identity.AccountStatus { return commandAuthority(f).statuses[id] }

	t.Run("inventory_merges_all_current_owners_without_retained_copies", func(t *testing.T) {
		expected := []string{f.actor, f.a, f.b, f.hidden}
		for range 550 {
			expected = append(expected, uuid.NewString())
		}
		for node, db := range f.admins {
			ids := expected[4:]
			if _, err := db.Exec(ctx, `INSERT INTO app.subjects(id,state,generation,version,provisioned)
    SELECT id,'ACTIVE',CASE WHEN (runtime.owner_bucket(id)<2048)=$2 THEN 1 ELSE 9 END,1,true FROM unnest($1::uuid[]) id`, ids, node == 0); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(ctx, `INSERT INTO app.owner_revisions(owner_id,spatial_revision)
    SELECT id,CASE WHEN (runtime.owner_bucket(id)<2048)=$2 THEN 1 ELSE 999 END FROM unnest($1::uuid[]) id`, ids, node == 0); err != nil {
				t.Fatal(err)
			}
		}
		// Retained metadata for existing B must not win over its current primary.
		if _, err := f.admins[0].Exec(ctx, `INSERT INTO app.owner_revisions(owner_id,spatial_revision) VALUES($1,999)`, f.b); err != nil {
			t.Fatal(err)
		}
		slices.Sort(expected)
		found := []string{}
		after := ""
		for range 3 {
			page, err := projection.ProjectionOwners(ctx, after)
			if err != nil || len(page.Items) > wire.PageSize {
				t.Fatal(page.Next, len(page.Items), err)
			}
			for _, item := range page.Items {
				if item.Generation != 1 || item.Revision != 1 || item.Tombstoned {
					t.Fatal("retained copy entered authoritative inventory", item)
				}
				found = append(found, item.OwnerID)
			}
			if page.Next == "" {
				break
			}
			if page.Next <= after {
				t.Fatal("inventory did not advance", page.Next)
			}
			after = page.Next
		}
		if !slices.Equal(found, expected) {
			t.Fatalf("incomplete inventory: got %d expected %d", len(found), len(expected))
		}
	})

	t.Run("snapshot_keyset_delta_and_revision_conflict_are_owner_scoped", func(t *testing.T) {
		if _, err := db.Exec(ctx, `INSERT INTO app.memories(owner_id,access_category_id,state,title,approved_location,location_source,created_by)
   SELECT $1,$2,'PUBLISHED','Projection point '||i,ST_SetSRID(ST_Point(69.25,41.31),4326),'MANUAL',$1 FROM generate_series(1,520) i`, f.b, f.categories[f.b]); err != nil {
			t.Fatal(err)
		}
		first, err := projection.ProjectionSnapshot(ctx, status(f.b), wire.SnapshotQuery{RecoveryEpoch: f.source.Epoch})
		if err != nil || len(first.Items) != wire.PageSize || first.Next == "" {
			t.Fatal(first.Next, len(first.Items), err)
		}
		last, err := projection.ProjectionSnapshot(ctx, status(f.b), wire.SnapshotQuery{RecoveryEpoch: f.source.Epoch, Revision: first.Revision.Revision, After: first.Next})
		if err != nil || len(last.Items) != 31 || last.Next != "" {
			t.Fatal(last.Next, len(last.Items), err)
		}
		if last.Items[0].ID <= first.Next || first.Items[0].Longitude != 69.25 {
			t.Fatal("wrong keyset or stale primary", last.Items[0])
		}
		title := "Changed projected memory"
		id := f.records[f.b][0]
		if _, err = commands.PatchMemory(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "PATCH /api/v1/memories/"+id), id, memoryVersion(t, db, id), memory.Patch{Title: memory.Optional[string]{Set: true, Value: &title}}); err != nil {
			t.Fatal(err)
		}
		query := wire.DeltaQuery{RecoveryEpoch: f.source.Epoch, Generation: 1, AfterRevision: first.Revision.Revision}
		delta, err := projection.ProjectionDelta(ctx, status(f.b), query)
		if err != nil || !delta.Complete || !slices.Equal(delta.ChangedIDs, []string{id}) || len(delta.Items) != 1 || delta.Items[0].ID != id {
			t.Fatal(delta, err)
		}
		if out, err := projection.ProjectionSnapshot(ctx, status(f.b), wire.SnapshotQuery{RecoveryEpoch: f.source.Epoch, Revision: first.Revision.Revision, After: first.Next}); fault.Code(err) != "version_conflict" || len(out.Items) != 0 {
			t.Fatal("partial old snapshot escaped", out, err)
		}
		if _, err = db.Exec(ctx, `DELETE FROM app.projection_changes WHERE owner_id=$1 AND revision=$2`, f.b, delta.Revision.Revision); err != nil {
			t.Fatal(err)
		}
		if gap, err := projection.ProjectionDelta(ctx, status(f.b), query); err != nil || gap.Complete || len(gap.ChangedIDs) != 0 || len(gap.Items) != 0 {
			t.Fatal("gap looked complete", gap, err)
		}
		same, err := projection.ProjectionSnapshot(ctx, status(f.a), wire.SnapshotQuery{RecoveryEpoch: f.source.Epoch})
		if err != nil || len(same.Items) != 23 {
			t.Fatal("co-located owner substitution", len(same.Items), err)
		}
		for _, point := range same.Items {
			if !slices.Contains(f.records[f.a], point.ID) {
				t.Fatal("wrong owner's point", point)
			}
		}
	})

	t.Run("trash_pages_are_complete_and_bound_to_one_revision", func(t *testing.T) {
		if _, err := db.Exec(ctx, `INSERT INTO app.memories(owner_id,access_category_id,state,title,state_before_trash,trashed_at,created_by)
   SELECT $1,$2,'TRASHED','Trash row '||i,'DRAFT',now(),$1 FROM generate_series(1,520) i`, f.b, f.categories[f.b]); err != nil {
			t.Fatal(err)
		}
		first, err := owner.TrashPage(ctx, status(f.b), storagewire.TrashQuery{RecoveryEpoch: f.source.Epoch})
		if err != nil || len(first.IDs) != storagewire.TrashPageSize || first.Next == "" {
			t.Fatal(first.Next, len(first.IDs), err)
		}
		q := storagewire.TrashQuery{RecoveryEpoch: f.source.Epoch, Revision: first.Revision, After: first.Next}
		last, err := owner.TrashPage(ctx, status(f.b), q)
		if err != nil || len(last.IDs) != 8 || last.Next != "" || last.IDs[0] <= first.Next {
			t.Fatal(last, err)
		}
		if _, err = db.Exec(ctx, `UPDATE app.owner_revisions SET spatial_revision=spatial_revision+1 WHERE owner_id=$1`, f.b); err != nil {
			t.Fatal(err)
		}
		if out, err := owner.TrashPage(ctx, status(f.b), q); fault.Code(err) != "version_conflict" || len(out.IDs) != 0 {
			t.Fatal(out, err)
		}
		if out, err := owner.TrashPage(ctx, status(f.a), storagewire.TrashQuery{RecoveryEpoch: f.source.Epoch}); err != nil || len(out.IDs) != 0 {
			t.Fatal("foreign trash exposed", out, err)
		}
	})

	t.Run("audit_uses_fresh_actor_facts_and_discards_failed_results", func(t *testing.T) {
		for _, owner := range []string{f.actor, f.a} {
			if _, err := f.admins[0].Exec(ctx, `INSERT INTO app.audit_events(owner_id,action,entity_type,entity_id,created_at)
    SELECT $1::uuid,($1::uuid)::text,'memory',gen_random_uuid(),now()-i*interval '1 second' FROM generate_series(1,55) i`, owner); err != nil {
				t.Fatal(err)
			}
		}
		window := auditwire.Window{Cutoff: time.Now(), CreatedAt: time.Now().Add(time.Hour), ID: "ffffffff-ffff-ffff-ffff-ffffffffffff"}
		page, err := owner.AuditWindow(ctx, f.actor, window)
		if err != nil || len(page.Items) != 51 {
			t.Fatal(len(page.Items), err)
		}
		for _, item := range page.Items {
			if item.Action != f.actor {
				t.Fatal("co-located owner's audit escaped", item)
			}
		}
		window.CreatedAt, window.ID = page.Items[50].CreatedAt, page.Items[50].ID
		if last, err := owner.AuditWindow(ctx, f.actor, window); err != nil || len(last.Items) != 4 {
			t.Fatal(len(last.Items), err)
		}
		directory.fail = f.actor
		out, err := owner.AuditWindow(ctx, f.actor, window)
		directory.fail = ""
		if fault.Code(err) != "dependency_unavailable" || len(out.Items) != 0 {
			t.Fatal(out, err)
		}
	})

	t.Run("provisioning_replays_and_rolls_back_every_local_effect", func(t *testing.T) {
		id := readOwner(t, f.catalog, "shard-b")
		fact := identity.AccountStatus{ID: id, State: "PENDING_VERIFICATION", Generation: 1, Version: 1, AuthVersion: 1}
		directory.inner.statuses[id] = fact
		service := provisioning.Service{Identity: archiveIdentityFixture{directory: directory}, Repository: owner, Epoch: f.source.Epoch}
		command := identity.ProvisionCommand{WorkflowID: uuid.NewString(), OwnerID: id, Generation: 1, RecoveryEpoch: f.source.Epoch}
		if _, err := db.Exec(ctx, `CREATE FUNCTION app.fixture_provision_failure() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'fixture fail' USING ERRCODE='40001';END;$$;
   CREATE TRIGGER fixture_provision_failure BEFORE INSERT ON app.account_provisioning FOR EACH ROW EXECUTE FUNCTION app.fixture_provision_failure()`); err != nil {
			t.Fatal(err)
		}
		err := service.Apply(ctx, command)
		if _, dropErr := db.Exec(ctx, `DROP TRIGGER fixture_provision_failure ON app.account_provisioning;DROP FUNCTION app.fixture_provision_failure()`); dropErr != nil {
			t.Fatal(dropErr)
		}
		if fault.Code(err) != "dependency_unavailable" {
			t.Fatal(err)
		}
		var count int
		if err = db.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.subjects WHERE id=$1)+(SELECT count(*) FROM app.owner_revisions WHERE owner_id=$1)+(SELECT count(*) FROM app.access_categories WHERE owner_id=$1)`, id).Scan(&count); err != nil || count != 0 {
			t.Fatal("partial provisioning survived", count, err)
		}
		for range 2 {
			if err = service.Apply(ctx, command); err != nil {
				t.Fatal(err)
			}
		}
		if err = db.QueryRow(ctx, `SELECT count(*) FROM app.access_categories WHERE owner_id=$1 AND is_private_system`, id).Scan(&count); err != nil || count != 1 {
			t.Fatal(count, err)
		}
		wrong := command
		wrong.WorkflowID = uuid.NewString()
		if err = service.Apply(ctx, wrong); fault.Code(err) != "state_conflict" {
			t.Fatal("workflow rebound", err)
		}
		if _, err = db.Exec(ctx, `DELETE FROM app.owner_revisions WHERE owner_id=$1`, id); err != nil {
			t.Fatal(err)
		}
		if err = service.Apply(ctx, command); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("missing provisioning metadata looked complete", err)
		}
		if _, err = db.Exec(ctx, `INSERT INTO app.owner_revisions(owner_id) VALUES($1)`, id); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("lookup_admission_is_shared_only_by_the_authoritative_owner_route", func(t *testing.T) {
		for range 30 {
			if err := owner.LimitLookup(ctx, f.actor); err != nil {
				t.Fatal(err)
			}
		}
		for range 2 {
			if err := owner.LimitLookup(ctx, f.actor); fault.Code(err) != "rate_limited" {
				t.Fatal("limit did not persist", err)
			}
		}
		var hits int
		if err := f.admins[0].QueryRow(ctx, `SELECT max(hits) FROM app.rate_limits WHERE key_hash=$1`, security.Hash("profile-lookup:"+f.actor)).Scan(&hits); err != nil || hits != 31 {
			t.Fatal(hits, err)
		}
		if err := db.QueryRow(ctx, `SELECT count(*) FROM app.rate_limits WHERE key_hash=$1`, security.Hash("profile-lookup:"+f.actor)).Scan(&hits); err != nil || hits != 0 {
			t.Fatal("another primary received quota state", hits, err)
		}
	})

	t.Run("private_transport_uses_real_mtls_and_fetches_authority_before_sql", func(t *testing.T) {
		server := &transport.Server{Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Projection: projection, StorageLifecycle: owner, Owners: archiveIdentityFixture{directory: directory}, Provisioner: provisioning.Service{Identity: archiveIdentityFixture{directory: directory}, Repository: owner, Epoch: f.source.Epoch}}
		httpServer := httptest.NewUnstartedServer(server.Handler())
		var err error
		httpServer.TLS, err = identitytls.Server(indexTLSFiles("memories"))
		if err != nil {
			t.Fatal(err)
		}
		httpServer.StartTLS()
		t.Cleanup(httpServer.Close)
		rpc := ownerServiceRPC(t, httpServer, "discovery")
		var snapshot wire.SnapshotPage
		if err = rpc.Call(ctx, "POST", "/internal/v1/projection-owners/"+f.b+"/snapshot", "", wire.SnapshotQuery{RecoveryEpoch: f.source.Epoch}, &snapshot); err != nil || snapshot.OwnerID != f.b || len(snapshot.Items) != wire.PageSize {
			t.Fatal(snapshot.OwnerID, len(snapshot.Items), err)
		}
		var delta wire.DeltaPage
		if err = rpc.Call(ctx, "POST", "/internal/v1/projection-owners/"+f.b+"/delta", "", wire.DeltaQuery{RecoveryEpoch: f.source.Epoch, Generation: 1, AfterRevision: snapshot.Revision.Revision}, &delta); err != nil || !delta.Complete || delta.OwnerID != f.b {
			t.Fatal(delta, err)
		}
		provisioned := readOwner(t, f.catalog, "shard-b")
		directory.inner.statuses[provisioned] = identity.AccountStatus{ID: provisioned, State: "PENDING_VERIFICATION", Generation: 1, Version: 1, AuthVersion: 1}
		command := identity.ProvisionCommand{OwnerID: provisioned, WorkflowID: uuid.NewString(), Generation: 1, RecoveryEpoch: f.source.Epoch}
		identityRPC := ownerServiceRPC(t, httpServer, "identity")
		for range 2 {
			if err = identityRPC.Call(ctx, "PUT", "/internal/v1/accounts/"+provisioned+"/provision", "", command, nil); err != nil {
				t.Fatal(err)
			}
		}
		var inventory wire.OwnersPage
		if err = rpc.Call(ctx, "GET", "/internal/v1/projection-owners", "", nil, &inventory); err != nil || len(inventory.Items) != wire.PageSize {
			t.Fatal(len(inventory.Items), err)
		}
		var trash storagewire.TrashPage
		media := ownerServiceRPC(t, httpServer, "media")
		if err = media.Call(ctx, "POST", "/internal/v1/storage-owners/"+f.b+"/trash", "", storagewire.TrashQuery{RecoveryEpoch: f.source.Epoch}, &trash); err != nil || len(trash.IDs) != storagewire.TrashPageSize {
			t.Fatal(len(trash.IDs), err)
		}
		response, err := media.HTTP.Get(httpServer.URL + "/internal/v1/projection-owners")
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusForbidden {
			t.Fatal("unapproved workload read projection inventory", response.StatusCode)
		}
		// The actual HTTP route must reject a well-formed status for another owner.
		wrong := &transport.Server{Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Projection: projection, Owners: substitutedOwnerStatus{owner: f.a, directory: directory}}
		wrongHTTP := httptest.NewUnstartedServer(wrong.Handler())
		wrongHTTP.TLS, err = identitytls.Server(indexTLSFiles("memories"))
		if err != nil {
			t.Fatal(err)
		}
		wrongHTTP.StartTLS()
		t.Cleanup(wrongHTTP.Close)
		wrongRPC := ownerServiceRPC(t, wrongHTTP, "discovery")
		encoded, _ := json.Marshal(wire.SnapshotQuery{RecoveryEpoch: f.source.Epoch})
		denied, err := wrongRPC.HTTP.Post(wrongHTTP.URL+"/internal/v1/projection-owners/"+f.b+"/snapshot", "application/json", bytes.NewReader(encoded))
		if err != nil {
			t.Fatal("expected an explicit HTTP refusal", err)
		}
		defer denied.Body.Close()
		var problem map[string]json.RawMessage
		if err = json.NewDecoder(denied.Body).Decode(&problem); err != nil || denied.StatusCode != http.StatusServiceUnavailable || string(problem["code"]) != `"dependency_unavailable"` || problem["items"] != nil {
			t.Fatal("Identity owner substitution was not explicitly rejected", denied.StatusCode, problem, err)
		}

	})

	t.Run("missing_revisions_restore_barriers_and_fences_never_return_partial_pages", func(t *testing.T) {
		var revision int64
		if err := db.QueryRow(ctx, `DELETE FROM app.owner_revisions WHERE owner_id=$1 RETURNING spatial_revision`, f.b).Scan(&revision); err != nil {
			t.Fatal(err)
		}
		if out, err := projection.ProjectionSnapshot(ctx, status(f.b), wire.SnapshotQuery{RecoveryEpoch: f.source.Epoch}); fault.Code(err) != "dependency_unavailable" || len(out.Items) != 0 {
			t.Fatal(out, err)
		}
		if out, err := projection.ProjectionDelta(ctx, status(f.b), wire.DeltaQuery{RecoveryEpoch: f.source.Epoch, Generation: 1, AfterRevision: 1}); fault.Code(err) != "dependency_unavailable" || len(out.Items) != 0 {
			t.Fatal(out, err)
		}
		if out, err := owner.TrashPage(ctx, status(f.b), storagewire.TrashQuery{RecoveryEpoch: f.source.Epoch}); fault.Code(err) != "dependency_unavailable" || len(out.IDs) != 0 {
			t.Fatal(out, err)
		}
		if _, err := db.Exec(ctx, `INSERT INTO app.owner_revisions(owner_id,spatial_revision) VALUES($1,$2)`, f.b, revision); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `UPDATE app.runtime_control SET restore_required=true WHERE singleton`); err != nil {
			t.Fatal(err)
		}
		out, err := projection.ProjectionOwners(ctx, "")
		if _, repairErr := db.Exec(ctx, `UPDATE app.runtime_control SET restore_required=false WHERE singleton`); repairErr != nil {
			t.Fatal(repairErr)
		}
		if fault.Code(err) != "dependency_unavailable" || len(out.Items) != 0 || out.Next != "" {
			t.Fatal("failed primary yielded partial inventory", out, err)
		}
		route, _ := f.catalog.Owner(f.b)
		if _, err := db.Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		if out, err := owner.TrashPage(ctx, status(f.b), storagewire.TrashQuery{RecoveryEpoch: f.source.Epoch}); fault.Code(err) != "dependency_unavailable" || len(out.IDs) != 0 {
			t.Fatal(out, err)
		}
		if _, err := db.Exec(ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `DELETE FROM app.runtime_control WHERE singleton`); err != nil {
			t.Fatal(err)
		}
		missing, missingErr := projection.ProjectionSnapshot(ctx, status(f.b), wire.SnapshotQuery{RecoveryEpoch: f.source.Epoch})
		if _, err := db.Exec(ctx, `INSERT INTO app.runtime_control(singleton,restore_required,recovery_epoch) VALUES(true,false,$1)`, f.source.Epoch); err != nil {
			t.Fatal(err)
		}
		if fault.Code(missingErr) != "dependency_unavailable" || len(missing.Items) != 0 {
			t.Fatal("missing runtime barrier looked like absent user data", missing, missingErr)
		}
		invalid := status(f.b)
		invalid.Provisioned = false
		if out, err := projection.ProjectionSnapshot(ctx, invalid, wire.SnapshotQuery{RecoveryEpoch: f.source.Epoch}); fault.Code(err) != "dependency_unavailable" || len(out.Items) != 0 {
			t.Fatal(out, err)
		}
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		if out, err := projection.ProjectionOwners(cancelled, ""); fault.Code(err) != "dependency_unavailable" || len(out.Items) != 0 {
			t.Fatal(out, err)
		}
		if _, err := f.admins[0].Exec(ctx, `UPDATE app.subjects SET state='DELETED',generation=2,version=2,tombstoned=true WHERE id=$1`, f.hidden); err != nil {
			t.Fatal(err)
		}
		if out, err := owner.AuditWindow(ctx, f.hidden, auditwire.Window{Cutoff: time.Now(), CreatedAt: time.Now(), ID: uuid.NewString()}); fault.Code(err) != "authentication_required" || len(out.Items) != 0 {
			t.Fatal("cached tombstone was bypassed", out, err)
		}
		deleted := status(f.hidden)
		deleted.State = "DELETED"
		deleted.Generation = 2
		deleted.Version = 2
		if out, err := projection.ProjectionSnapshot(ctx, deleted, wire.SnapshotQuery{RecoveryEpoch: f.source.Epoch}); err != nil || !out.Tombstoned || len(out.Items) != 0 {
			t.Fatal(out, err)
		}
	})
}

func TestOwnerServicesWithUnrelatedPausedPrimary(t *testing.T) {
	f := testkit.SQLShards(t, "mp_memories_owner_services")
	_, router := memoryReadRouterWithLimit(t, f, 1, 1)
	db, err := pgx.Connect(t.Context(), f.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	id := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	status := identity.AccountStatus{ID: id, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true}
	directory := &socialDirectory{inner: &commandDirectory{statuses: map[string]identity.AccountStatus{id: status}}, admins: []*pgx.Conn{db}}
	owner, err := postgres.NewRoutedOwnerServices(router, directory)
	if err != nil {
		t.Fatal(err)
	}
	projection, err := postgres.NewRoutedProjections(router)
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	if _, err = projection.ProjectionSnapshot(t.Context(), status, wire.SnapshotQuery{RecoveryEpoch: f.Epoch}); err != nil {
		t.Fatal(err)
	}
	var revision int64
	if err = db.QueryRow(t.Context(), `SELECT spatial_revision FROM app.owner_revisions WHERE owner_id=$1`, id).Scan(&revision); err != nil {
		t.Fatal(err)
	}
	if out, err := projection.ProjectionDelta(t.Context(), status, wire.DeltaQuery{RecoveryEpoch: f.Epoch, Generation: 1, AfterRevision: revision}); err != nil || !out.Complete {
		t.Fatal(out, err)
	}
	if _, err = owner.TrashPage(t.Context(), status, storagewire.TrashQuery{RecoveryEpoch: f.Epoch}); err != nil {
		t.Fatal(err)
	}
	if _, err = owner.AuditWindow(t.Context(), id, auditwire.Window{Cutoff: time.Now(), CreatedAt: time.Now().Add(time.Hour), ID: uuid.NewString()}); err != nil {
		t.Fatal(err)
	}
	if err = owner.LimitLookup(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	command := identity.ProvisionCommand{OwnerID: id, WorkflowID: uuid.NewString(), Generation: 1, RecoveryEpoch: f.Epoch}
	if err = owner.Provision(t.Context(), command, status); err != nil {
		t.Fatal(err)
	}
	t.Logf("Healthy B completed snapshot, delta, trash, audit, lookup admission and provisioning with A physically paused in %s", time.Since(started))
	call, cancel := context.WithTimeout(t.Context(), 350*time.Millisecond)
	defer cancel()
	inventory, err := projection.ProjectionOwners(call, "")
	if fault.Code(err) != "dependency_unavailable" || len(inventory.Items) != 0 || inventory.Next != "" {
		t.Fatal("unavailable inventory advertised a partial success", inventory, err)
	}
	waitRoutedCancellation(t, router, []*pgx.Conn{db})
}
