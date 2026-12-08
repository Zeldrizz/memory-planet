//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	archivewire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/deletion"
	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/memories/internal/provisioning"
	"memoryplanet/memories/internal/transport"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/testkit"
)

func deletingStatus(status identity.AccountStatus) identity.AccountStatus {
	status.State = "DELETING"
	status.Generation++
	status.Version++
	status.AuthVersion++
	return status
}

// The native fixture acknowledges exact retained envelope hashes. Multi-region
// journal persistence is a separate service verification, not implied here.
func acknowledgeDeletionJournal(t *testing.T, repository *postgres.RoutedJobs, owner string) {
	t.Helper()
	for range 16 {
		job, err := repository.Claim(t.Context(), []string{"PRIVACY_JOURNAL"}, "memories-privacy")
		if err != nil {
			t.Fatal(err)
		}
		if job == nil {
			continue
		}
		raw, err := repository.JournalEnvelope(t.Context(), *job)
		if err != nil {
			t.Fatal(err)
		}
		if err = repository.AcknowledgePrivacy(t.Context(), *job, privacy.Receipt{ID: job.AggregateID, Reference: privacy.HexHash(raw)}); err != nil {
			t.Fatal(err)
		}
		if err = repository.Finish(t.Context(), *job, "SUCCEEDED"); err != nil {
			t.Fatal(err)
		}
		if job.OwnerID == owner {
			return
		}
	}
	t.Fatal("owner deletion journal was not acknowledged")
}

func TestRoutedOwnerDeletion(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_deletions")
	prepareCommandOwners(t, f)
	_, router := memoryReadRouterWithLimit(t, f.source, 1, 1)
	directory := &socialDirectory{inner: commandAuthority(f), admins: f.admins}
	owner, err := postgres.NewRoutedOwnerServices(router, directory)
	if err != nil {
		t.Fatal(err)
	}
	jobs, err := postgres.NewRoutedJobs(router)
	if err != nil {
		t.Fatal(err)
	}
	commands, err := postgres.NewRoutedCommands(router, access.Service{Directory: directory, Relations: noCommandRelations{}}, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	logical, err := postgres.NewRoutedAttachments(router)
	if err != nil {
		t.Fatal(err)
	}
	archives, err := postgres.NewRoutedArchives(router)
	if err != nil {
		t.Fatal(err)
	}
	exporter, importer, archiveAuthority := archiveServices(t, archives, directory, f.source.Nodes, f.source.Epoch)
	service := deletion.Service{Identity: archiveIdentityFixture{directory: directory}, Repository: owner, Epoch: f.source.Epoch, Keys: memoryReadKeys()}
	ctx, db := t.Context(), f.admins[1]
	enter := func(id string) identity.DeleteCommand {
		directory.inner.statuses[id] = deletingStatus(directory.inner.statuses[id])
		return identity.DeleteCommand{OwnerID: id, WorkflowID: uuid.NewString(), Generation: directory.inner.statuses[id].Generation, RecoveryEpoch: f.source.Epoch}
	}
	var command identity.DeleteCommand

	t.Run("bounded_owner_cleanup_fences_reads_and_waits_for_exact_journal", func(t *testing.T) {
		if _, err := db.Exec(ctx, `INSERT INTO app.memories(owner_id,access_category_id,title,state,created_by)
   SELECT $1,$2,'Private bulk row '||i,'DRAFT',$1 FROM generate_series(1,225)i`, f.b, f.categories[f.b]); err != nil {
			t.Fatal(err)
		}
		// Already-purged rows can still contain a standalone capture/POI field.
		if _, err := db.Exec(ctx, `INSERT INTO app.memories(owner_id,access_category_id,state,capture_utc,capture_timezone,capture_timezone_status,place_provider,place_provider_reference)
   VALUES($1,$2,'PURGED',now(),'Asia/Tashkent','KNOWN_ZONE','photon','retained-place')`, f.b, f.categories[f.b]); err != nil {
			t.Fatal(err)
		}
		_ = readyMaterial(t, f, logical, f.b, f.records[f.b][0])
		for _, node := range []struct {
			kind  library.Kind
			path  string
			input library.Input
		}{
			{library.Tag, "tags", library.Input{Name: "Private tag"}},
			{library.Collection, "collections", library.Input{Title: "Private album"}},
			{library.Group, "audience-groups", library.Input{Name: "Private group"}},
		} {
			if _, err := commands.CreateLibrary(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "POST /api/v1/"+node.path), node.kind, node.input); err != nil {
				t.Fatal(err)
			}
		}
		exported := archiveWorkflow(f.b, "EXPORT", f.source.Epoch)
		archiveAuthority.set(exported, "RUNNING", false)
		if _, err := exporter.Create(ctx, exported); err != nil {
			t.Fatal(err)
		}
		imported := archiveWorkflow(f.b, "IMPORT", f.source.Epoch)
		archiveAuthority.set(imported, "APPLYING", false)
		item := archivewire.ImportMemoryRequest{Workflow: imported, Key: uuid.NewString(), Content: json.RawMessage(`{"title":"Imported private row"}`)}
		if _, err := importer.Memory(ctx, item); err != nil {
			t.Fatal(err)
		}
		if _, err := importer.File(ctx, nativeImportFile(imported, item.Key)); err != nil {
			t.Fatal(err)
		}
		command = enter(f.b)
		out, err := service.Apply(ctx, command)
		if err != nil || !out.Fenced || out.Complete {
			t.Fatal(out, err)
		}
		var advanced int
		if err = db.QueryRow(ctx, `SELECT count(*) FROM app.memories WHERE owner_id=$1 AND version>1`, f.b).Scan(&advanced); err != nil || advanced > 101 || advanced < 100 {
			t.Fatal("unbounded cleanup batch", advanced, err)
		}
		if out, err := f.reads.Memory(ctx, f.fresh(), f.b, f.records[f.b][0]); fault.Code(err) != "resource_not_found" || out.ID != "" {
			t.Fatal("old access facts bypassed deletion fence", out, err)
		}
		for range 8 {
			if out, err = service.Apply(ctx, command); err != nil || out.Complete || !out.Fenced {
				t.Fatal(out, err)
			}
		}
		var safe bool
		if err = db.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM app.memories WHERE owner_id=$1 AND (title<>'' OR body_markdown<>'' OR capture_utc IS NOT NULL OR capture_timezone IS NOT NULL OR place_provider_reference IS NOT NULL))
   AND NOT EXISTS(SELECT 1 FROM app.export_snapshot_items i JOIN app.export_snapshots e ON e.id=i.snapshot_id WHERE e.owner_id=$1)
   AND NOT EXISTS(SELECT 1 FROM app.upload_sagas WHERE owner_id=$1 AND preparation ? 'input')`, f.b).Scan(&safe); err != nil || !safe {
			t.Fatal("private metadata survived batches", safe, err)
		}
		acknowledgeDeletionJournal(t, jobs, f.b)
		for range 2 {
			if out, err = service.Apply(ctx, command); err != nil || !out.Fenced || !out.Complete {
				t.Fatal(out, err)
			}
		}
		var count int
		if err = db.QueryRow(ctx, `SELECT count(*) FROM app.privacy_intents WHERE owner_id=$1 AND action='ACCOUNT_DELETE'`, f.b).Scan(&count); err != nil || count != 1 {
			t.Fatal("retry duplicated deletion intent", count, err)
		}
		if err = db.QueryRow(ctx, `SELECT count(*) FROM app.attachment_actions WHERE owner_id=$1 AND kind='DETACH'`, f.b).Scan(&count); err != nil || count != 2 {
			t.Fatal("retry duplicated cleanup action", count, err)
		}
		// A deliberately misplaced historical copy is never used as a fallback.
		var title string
		if err = f.admins[0].QueryRow(ctx, `SELECT title FROM app.memories WHERE id=$1`, f.records[f.b][0]).Scan(&title); err != nil || title != "Stale misplaced copy" {
			t.Fatal("another primary was modified", title, err)
		}
	})

	t.Run("same_primary_workflow_substitution_and_late_provision_are_rejected", func(t *testing.T) {
		first := enter(f.actor)
		if out, err := service.Apply(ctx, first); err != nil || !out.Fenced || out.Complete {
			t.Fatal(out, err)
		}
		wrong := first
		wrong.OwnerID = f.a
		directory.inner.statuses[f.a] = deletingStatus(directory.inner.statuses[f.a])
		if out, err := service.Apply(ctx, wrong); fault.Code(err) != "state_conflict" || out.Fenced || out.OwnerID != "" {
			t.Fatal("co-located owner reused workflow", out, err)
		}
		// Restore only the test authority: the failed SQL root must not have fenced A.
		directory.inner.statuses[f.a] = commandAuthority(f).statuses[f.a]
		var active bool
		if err := f.admins[0].QueryRow(ctx, `SELECT state='ACTIVE' AND NOT tombstoned FROM app.subjects WHERE id=$1`, f.a).Scan(&active); err != nil || !active {
			t.Fatal(active, err)
		}
		old := commandAuthority(f).statuses[f.b]
		if err := owner.Provision(ctx, identity.ProvisionCommand{OwnerID: f.b, WorkflowID: uuid.NewString(), Generation: 1, RecoveryEpoch: f.source.Epoch}, old); fault.Code(err) != "state_conflict" {
			t.Fatal("late provision resurrected deleted owner", err)
		}
		changed := command
		changed.WorkflowID = uuid.NewString()
		if out, err := service.Apply(ctx, changed); fault.Code(err) != "state_conflict" || out.Complete {
			t.Fatal(out, err)
		}
	})

	t.Run("damaged_journal_or_false_completion_marker_cannot_acknowledge", func(t *testing.T) {
		c := enter(f.hidden)
		if _, err := service.Apply(ctx, c); err != nil {
			t.Fatal(err)
		}
		var id, hash string
		var raw []byte
		if err := f.admins[0].QueryRow(ctx, `SELECT p.id::text,p.envelope_hash,p.envelope FROM app.account_deletions a JOIN app.privacy_intents p ON p.id=a.privacy_intent_id WHERE a.owner_id=$1`, f.hidden).Scan(&id, &hash, &raw); err != nil {
			t.Fatal(err)
		}
		if _, err := f.admins[0].Exec(ctx, `UPDATE app.privacy_intents SET envelope_hash=$2 WHERE id=$1`, id, strings.Repeat("b", 64)); err != nil {
			t.Fatal(err)
		}
		if out, err := service.Apply(ctx, c); fault.Code(err) != "dependency_unavailable" || out.Fenced || out.Complete {
			t.Fatal(out, err)
		}
		if _, err := f.admins[0].Exec(ctx, `UPDATE app.privacy_intents SET envelope_hash=$2,owner_id=$3 WHERE id=$1`, id, hash, f.a); err != nil {
			t.Fatal(err)
		}
		if out, err := service.Apply(ctx, c); fault.Code(err) != "dependency_unavailable" || out.Fenced {
			t.Fatal(out, err)
		}
		forged, err := privacysink.Encrypt(memoryReadKeys(), privacy.Intent{ID: id, Producer: "memories", OwnerID: f.a, Generation: c.Generation, Action: "ACCOUNT_DELETE", Targets: json.RawMessage(`{"owner_id":"` + f.a + `"}`), CreatedAt: time.Now()})
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := forged.Encode()
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.admins[0].Exec(ctx, `UPDATE app.privacy_intents SET owner_id=$2,envelope=$3,envelope_hash=$4 WHERE id=$1`, id, f.hidden, encoded, privacy.HexHash(encoded)); err != nil {
			t.Fatal(err)
		}
		if out, err := service.Apply(ctx, c); fault.Code(err) != "dependency_unavailable" || out.Complete {
			t.Fatal("ciphertext owner was not verified", out, err)
		}
		noncanonical := append([]byte(" "), raw...)
		if _, err = f.admins[0].Exec(ctx, `UPDATE app.privacy_intents SET envelope=$2,envelope_hash=$3,state='DURABLE',journal_reference=$3 WHERE id=$1`, id, noncanonical, privacy.HexHash(noncanonical)); err != nil {
			t.Fatal(err)
		}
		if out, err := service.Apply(ctx, c); fault.Code(err) != "dependency_unavailable" || out.Complete {
			t.Fatal("noncanonical envelope was accepted as journal proof", out, err)
		}
		if _, err = f.admins[0].Exec(ctx, `UPDATE app.privacy_intents SET envelope=$2,envelope_hash=$3,state='DURABLE',journal_reference=$3 WHERE id=$1`, id, raw, hash); err != nil {
			t.Fatal(err)
		}
		if _, err = f.admins[0].Exec(ctx, `UPDATE app.account_deletions SET completed_at=now() WHERE owner_id=$1`, f.hidden); err != nil {
			t.Fatal(err)
		}
		if _, err = f.admins[0].Exec(ctx, `UPDATE app.memories SET title='Residual content' WHERE id=$1`, f.records[f.hidden][0]); err != nil {
			t.Fatal(err)
		}
		if out, err := service.Apply(ctx, c); fault.Code(err) != "dependency_unavailable" || out.Complete {
			t.Fatal("timestamp concealed uncleared content", out, err)
		}
		if _, err = f.admins[0].Exec(ctx, `UPDATE app.account_deletions SET completed_at=NULL WHERE owner_id=$1`, f.hidden); err != nil {
			t.Fatal(err)
		}
		if out, err := service.Apply(ctx, c); err != nil || !out.Complete {
			t.Fatal("repaired proof did not resume", out, err)
		}
	})

	t.Run("accepted_unapplied_commands_must_settle_before_completion", func(t *testing.T) {
		input := createInput("Never applied after account deletion")
		c := ownerMutation(f.a, "POST /api/v1/memories")
		rejectOwnerReceipt(t, f.admins[0], true)
		_, err := commands.CreateMemory(ctx, actorSnapshot(f, f.a), f.a, c, input)
		rejectOwnerReceipt(t, f.admins[0], false)
		if fault.Code(err) != "dependency_unavailable" {
			t.Fatal(err)
		}
		workflow := ownerWorkflowID(t, f.admins[0], c)
		remove := enter(f.a)
		if out, err := service.Apply(ctx, remove); err != nil || !out.Fenced || out.Complete {
			t.Fatal(out, err)
		}
		acknowledgeDeletionJournal(t, jobs, f.a)
		if out, err := service.Apply(ctx, remove); err != nil || out.Complete {
			t.Fatal("accepted source payload was forgotten", out, err)
		}
		if err = commands.Execute(ctx, f.a, workflow); err != nil {
			t.Fatal(err)
		}
		var erased bool
		if err = f.admins[0].QueryRow(ctx, `SELECT state='FAILED' AND payload_encrypted IS NULL AND payload_key_id IS NULL FROM app.owner_commands WHERE id=$1`, workflow).Scan(&erased); err != nil || !erased {
			t.Fatal(erased, err)
		}
		if out, err := service.Apply(ctx, remove); err != nil || !out.Complete {
			t.Fatal(out, err)
		}
	})

	t.Run("fresh_authority_epoch_cancellation_and_owner_fences_are_required", func(t *testing.T) {
		directory.fail = f.b
		out, err := service.Apply(ctx, command)
		directory.fail = ""
		if fault.Code(err) != "dependency_unavailable" || out.Fenced {
			t.Fatal(out, err)
		}
		wrong := command
		wrong.RecoveryEpoch = uuid.NewString()
		if out, err := service.Apply(ctx, wrong); fault.Code(err) != "state_conflict" || out.Complete {
			t.Fatal(out, err)
		}
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		if out, err := owner.DeleteAccount(cancelled, command, directory.inner.statuses[f.b], memoryReadKeys()); fault.Code(err) != "dependency_unavailable" || out.Fenced {
			t.Fatal(out, err)
		}
		route, _ := f.catalog.Owner(f.b)
		if _, err := db.Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		if out, err := service.Apply(ctx, command); fault.Code(err) != "dependency_unavailable" || out.Fenced {
			t.Fatal(out, err)
		}
		if _, err := db.Exec(ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("real_private_http_deletion_route_keeps_identity_workload_boundary", func(t *testing.T) {
		api := &transport.Server{Deleter: service, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
		server := httptest.NewUnstartedServer(api.Handler())
		var err error
		server.TLS, err = identitytls.Server(indexTLSFiles("memories"))
		if err != nil {
			t.Fatal(err)
		}
		server.StartTLS()
		t.Cleanup(server.Close)
		rpc := ownerServiceRPC(t, server, "identity")
		var result identity.DeleteReceipt
		path := "/internal/v1/accounts/" + f.b + "/deletion-fences/2"
		if err = rpc.Call(ctx, "PUT", path, "", command, &result); err != nil || !result.Complete || result.OwnerID != f.b {
			t.Fatal(result, err)
		}
		media := ownerServiceRPC(t, server, "media")
		request, _ := http.NewRequestWithContext(ctx, "PUT", server.URL+path, nil)
		response, err := media.HTTP.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusForbidden {
			t.Fatal("Media could impersonate Identity deletion", response.StatusCode)
		}
	})

	t.Run("failed_first_batch_rolls_back_fence_intent_job_and_content", func(t *testing.T) {
		id := readOwner(t, f.catalog, "shard-b")
		status := commandAuthority(f).statuses[f.b]
		status.ID = id
		status.Handle = "rollback_owner"
		status.State = "ACTIVE"
		directory.inner.statuses[id] = status
		setup := provisioning.Service{Identity: archiveIdentityFixture{directory: directory}, Repository: owner, Epoch: f.source.Epoch}
		if err := setup.Apply(ctx, identity.ProvisionCommand{OwnerID: id, WorkflowID: uuid.NewString(), Generation: 1, RecoveryEpoch: f.source.Epoch}); err != nil {
			t.Fatal(err)
		}
		snapshot, err := (access.Service{Directory: directory}).PrepareOwners(ctx, id, []string{id})
		if err != nil {
			t.Fatal(err)
		}
		created, err := commands.CreateMemory(ctx, snapshot, id, ownerMutation(id, "POST /api/v1/memories"), createInput("Rollback private body"))
		if err != nil {
			t.Fatal(err)
		}
		remove := enter(id)
		if _, err = db.Exec(ctx, `CREATE FUNCTION app.fixture_delete_failure() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'fixture fail' USING ERRCODE='40001';END;$$;
   CREATE TRIGGER fixture_delete_failure BEFORE INSERT ON app.account_deletions FOR EACH ROW EXECUTE FUNCTION app.fixture_delete_failure()`); err != nil {
			t.Fatal(err)
		}
		out, err := service.Apply(ctx, remove)
		if _, dropErr := db.Exec(ctx, `DROP TRIGGER fixture_delete_failure ON app.account_deletions;DROP FUNCTION app.fixture_delete_failure()`); dropErr != nil {
			t.Fatal(dropErr)
		}
		if fault.Code(err) != "dependency_unavailable" || out.Fenced || out.OwnerID != "" {
			t.Fatal("failed root leaked a fence receipt", out, err)
		}
		var safe bool
		if err = db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.subjects WHERE id=$1 AND state='ACTIVE' AND NOT tombstoned)
   AND EXISTS(SELECT 1 FROM app.memories WHERE id=$2 AND title='Rollback private body')
   AND NOT EXISTS(SELECT 1 FROM app.privacy_intents WHERE owner_id=$1)
   AND NOT EXISTS(SELECT 1 FROM app.jobs WHERE owner_id=$1 AND kind='PRIVACY_JOURNAL')`, id, created.ID).Scan(&safe); err != nil || !safe {
			t.Fatal("partial deletion escaped rollback", safe, err)
		}
		if out, err = service.Apply(ctx, remove); err != nil || !out.Fenced || out.Complete {
			t.Fatal(out, err)
		}
		raw, _ := json.Marshal(remove)
		if _, err = db.Exec(ctx, `CREATE TABLE app.deletion_fixture(command jsonb NOT NULL)`); err != nil {
			t.Fatal(err)
		}
		if _, err = db.Exec(ctx, `INSERT INTO app.deletion_fixture VALUES($1)`, raw); err != nil {
			t.Fatal(err)
		}
	})
}

func TestOwnerDeletionWithUnrelatedPausedPrimary(t *testing.T) {
	f := testkit.SQLShards(t, "mp_memories_deletions")
	_, router := memoryReadRouterWithLimit(t, f, 1, 1)
	db, err := pgx.Connect(t.Context(), f.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	var command identity.DeleteCommand
	var raw []byte
	if err = db.QueryRow(t.Context(), `SELECT command FROM app.deletion_fixture`).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(raw, &command); err != nil {
		t.Fatal(err)
	}
	status := identity.AccountStatus{ID: command.OwnerID, State: "DELETING", Generation: command.Generation, Version: 2, AuthVersion: 2, Provisioned: true}
	directory := &socialDirectory{inner: &commandDirectory{statuses: map[string]identity.AccountStatus{command.OwnerID: status}}, admins: []*pgx.Conn{db}}
	owner, err := postgres.NewRoutedOwnerServices(router, directory)
	if err != nil {
		t.Fatal(err)
	}
	jobs, err := postgres.NewRoutedJobs(router)
	if err != nil {
		t.Fatal(err)
	}
	service := deletion.Service{Identity: archiveIdentityFixture{directory: directory}, Repository: owner, Epoch: f.Epoch, Keys: memoryReadKeys()}
	started := time.Now()
	if out, err := service.Apply(t.Context(), command); err != nil || !out.Fenced || out.Complete {
		t.Fatal(out, err)
	}
	acknowledgeDeletionJournal(t, jobs, command.OwnerID)
	if out, err := service.Apply(t.Context(), command); err != nil || !out.Complete {
		t.Fatal(out, err)
	}
	t.Logf("Healthy B fenced, scrubbed, acknowledged its logical journal and completed deletion with A physically paused in %s", time.Since(started))
}
