//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/memories/internal/uploads"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/testkit"
)

func nativeUploadInput() wire.Input {
	return wire.Input{Filename: " moment.png ", Bytes: 4096, MIME: "image/png; charset=utf-8", SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
}

func TestRoutedUploads(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_uploads")
	prepareCommandOwners(t, f)
	_, router := memoryReadRouterWithLimit(t, f.source, 1, 1)
	directory := &socialDirectory{inner: commandAuthority(f), admins: f.admins}
	source := access.Service{Directory: directory, Relations: noCommandRelations{}}
	commands, err := postgres.NewRoutedCommands(router, source, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	repository, err := postgres.NewRoutedUploads(router, directory)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	album := uuid.NewString()
	memoryID := f.records[f.b][0]
	if _, err = f.admins[1].Exec(ctx, `INSERT INTO app.collections(id,owner_id,title,share_with_friends,collaborative)
    VALUES($1,$2,'Upload collaboration',false,false)`, album, f.b); err != nil {
		t.Fatal(err)
	}
	if _, err = f.admins[1].Exec(ctx, `INSERT INTO app.collection_members(collection_id,user_id,role) VALUES($1,$2,'editor')`, album, f.actor); err != nil {
		t.Fatal(err)
	}
	if _, err = f.admins[1].Exec(ctx, `INSERT INTO app.collection_memories(collection_id,memory_id,owner_id,position) VALUES($1,$2,$3,1)`, album, memoryID, f.b); err != nil {
		t.Fatal(err)
	}
	start := func(t *testing.T, actor, owner, id string) memory.Mutation {
		t.Helper()
		out, err := commands.StartUpload(ctx, actorSnapshot(f, actor), owner,
			ownerMutation(actor, "POST /api/v1/memories/"+id+"/uploads"), id, nativeUploadInput(), 1<<30)
		if err != nil || !out.Pending || out.Status != 201 {
			t.Fatal("upload admission", out, err)
		}
		return out
	}
	var admitted memory.Mutation
	var original wire.Preparation
	t.Run("cross_primary_admission_preserves_owner_author_and_global_key_binding", func(t *testing.T) {
		input := nativeUploadInput()
		command := ownerMutation(f.actor, "POST /api/v1/memories/"+memoryID+"/uploads")
		admitted, err = commands.StartUpload(ctx, f.fresh(), f.b, command, memoryID, input, 1<<30)
		if err != nil || admitted.Status != 201 || !admitted.Pending || admitted.Replayed {
			t.Fatal(admitted, err)
		}
		work, err := repository.UploadPreparation(ctx, f.b, admitted.ID)
		if err != nil || work.State != "PENDING" || work.Preparation.Fence.OwnerID != f.b || work.Preparation.Fence.MemoryID != memoryID ||
			work.Preparation.Input.Filename != "moment.png" || work.Preparation.Input.MIME != "image/png" || input.Filename != " moment.png " {
			t.Fatal("wrong owner or changed caller input", work, input, err)
		}
		original = work.Preparation
		replay, err := commands.StartUpload(ctx, f.fresh(), f.b, command, memoryID, input, 1<<30)
		if err != nil || replay.ID != admitted.ID || !replay.Pending || !replay.Replayed {
			t.Fatal("replay allocated a second upload", replay, err)
		}
		changed := input
		changed.Bytes++
		if _, err = commands.StartUpload(ctx, f.fresh(), f.b, command, memoryID, changed, 1<<30); fault.Code(err) != "idempotency_conflict" {
			t.Fatal("same key accepted a changed file with the same caller hash", err)
		}
		if _, err = commands.StartUpload(ctx, f.fresh(), f.a, command, memoryID, input, 1<<30); fault.Code(err) != "idempotency_conflict" {
			t.Fatal("same key moved its target primary", err)
		}
		var creator string
		var sagas, slots, jobs int
		if err = f.admins[1].QueryRow(ctx, `SELECT actor_id::text FROM app.upload_sagas WHERE id=$1`, admitted.ID).Scan(&creator); err != nil || creator != f.actor {
			t.Fatal("contributor attribution lost", creator, err)
		}
		if err = f.admins[1].QueryRow(ctx, `SELECT (SELECT count(*) FROM app.upload_sagas WHERE id=$1),
    (SELECT count(*) FROM app.attachment_slots WHERE upload_session_id=$1),
    (SELECT count(*) FROM app.jobs WHERE kind='UPLOAD_SAGA' AND aggregate_id=$1)`, admitted.ID).Scan(&sagas, &slots, &jobs); err != nil || sagas != 1 || slots != 1 || jobs != 1 {
			t.Fatal("upload was not admitted atomically", sagas, slots, jobs, err)
		}
	})
	t.Run("unknown_Media_outcome_restarts_with_the_same_fence_without_SQL_across_RPC", func(t *testing.T) {
		port, err := repository.ForOwner(f.b)
		if err != nil {
			t.Fatal(err)
		}
		calls := 0
		media := mediaPreparation(func(ctx context.Context, input wire.Preparation) (wire.Prepared, error) {
			calls++
			proof, err := repository.ProveUploadPreparation(ctx, f.b, admitted.ID)
			if err != nil || proof.Fence != original.Fence || input.Fence != original.Fence {
				return wire.Prepared{}, errors.New("current proof changed the admitted fence")
			}
			if calls == 1 {
				return wire.Prepared{}, errors.New("response lost after physical reservation")
			}
			return wire.Prepared{Fence: input.Fence, RequestHash: input.RequestHash}, nil
		})
		coordinator := uploads.Coordinator{Repository: port, Media: media}
		if err = coordinator.Once(ctx, admitted.ID); err == nil {
			t.Fatal("unknown outcome became a definitive success")
		}
		work, err := repository.UploadPreparation(ctx, f.b, admitted.ID)
		if err != nil || work.State != "PENDING" {
			t.Fatal("unknown outcome released a possibly committed reservation", work, err)
		}
		restarted, err := postgres.NewRoutedUploads(router, directory)
		if err != nil {
			t.Fatal(err)
		}
		port, err = restarted.ForOwner(f.b)
		if err != nil {
			t.Fatal(err)
		}
		coordinator.Repository = port
		if err = coordinator.Once(ctx, admitted.ID); err != nil {
			t.Fatal(err)
		}
		if err = coordinator.Once(ctx, admitted.ID); err != nil || calls != 2 {
			t.Fatal("bound saga reserved quota again", calls, err)
		}
		access, err := restarted.AuthorizeUpload(ctx, f.fresh(), f.b, admitted.ID, true)
		if err != nil || !access.Mutable || access.Fence != original.Fence {
			t.Fatal("original contributor could not continue the bound upload", access, err)
		}
		var boundEvents int
		if err = f.admins[1].QueryRow(ctx, `SELECT count(*) FROM runtime.outbox WHERE owner_id=$1
            AND convert_from(envelope,'UTF8')::jsonb->>'type'='memories.attachment.bound.v1'
            AND convert_from(envelope,'UTF8')::jsonb->>'aggregate_id'=$2`, f.b, original.Fence.AssetID).Scan(&boundEvents); err != nil || boundEvents != 1 {
			t.Fatal("saga replay published another binding event", boundEvents, err)
		}
		var author string
		if err = f.admins[1].QueryRow(ctx, `SELECT actor_id::text FROM app.audit_events WHERE entity_id=$1 AND action='attachment.bound'`, original.Fence.AssetID).Scan(&author); err != nil || author != f.actor {
			t.Fatal("binding audit attributed the owner instead of the contributor", author, err)
		}
	})
	t.Run("target_rollback_and_source_lost_ack_preserve_one_admission", func(t *testing.T) {
		command := ownerMutation(f.actor, "POST /api/v1/memories/"+memoryID+"/uploads")
		var before int
		if err := f.admins[1].QueryRow(ctx, `SELECT count(*) FROM app.upload_sagas`).Scan(&before); err != nil {
			t.Fatal(err)
		}
		rejectOwnerReceipt(t, f.admins[1], true)
		_, err := commands.StartUpload(ctx, f.fresh(), f.b, command, memoryID, nativeUploadInput(), 1<<30)
		if fault.Code(err) != "dependency_unavailable" {
			t.Fatal("target receipt failure was not observed", err)
		}
		var after int
		if err = f.admins[1].QueryRow(ctx, `SELECT count(*) FROM app.upload_sagas`).Scan(&after); err != nil || after != before {
			t.Fatal("saga escaped a failed target transaction", after, before, err)
		}
		rejectOwnerReceipt(t, f.admins[1], false)
		rejectOwnerAck(t, f.admins[0], true)
		_, err = commands.StartUpload(ctx, f.fresh(), f.b, command, memoryID, nativeUploadInput(), 1<<30)
		if fault.Code(err) != "dependency_unavailable" {
			t.Fatal("source acknowledgement failure was not observed", err)
		}
		workflowID := ownerWorkflowID(t, f.admins[0], command)
		var acceptedID string
		if err = f.admins[1].QueryRow(ctx, `SELECT outcome#>>'{result,id}' FROM app.owner_command_receipts WHERE id=$1`, workflowID).Scan(&acceptedID); err != nil {
			t.Fatal(err)
		}
		rejectOwnerAck(t, f.admins[0], false)
		directory.fail = f.actor
		restarted, err := postgres.NewRoutedCommands(router, source, memoryReadKeys())
		if err == nil {
			err = restarted.Execute(ctx, f.actor, workflowID)
		}
		directory.fail = ""
		if err != nil {
			t.Fatal("retained target receipt required another permission RPC", err)
		}
		replay, err := restarted.StartUpload(ctx, f.fresh(), f.b, command, memoryID, nativeUploadInput(), 1<<30)
		if err != nil || !replay.Replayed || replay.ID != acceptedID || !replay.Pending {
			t.Fatal("lost acknowledgement changed the upload identity", replay, err)
		}
	})
	t.Run("same_primary_wrong_owner_and_revoked_editor_cannot_access_an_upload", func(t *testing.T) {
		own := start(t, f.actor, f.actor, f.records[f.actor][0])
		if _, err := repository.UploadPreparation(ctx, f.a, own.ID); fault.Code(err) != "resource_not_found" {
			t.Fatal("same-primary owner hint returned another owner's preparation", err)
		}
		if _, err := repository.ProveUploadPreparation(ctx, f.a, own.ID); fault.Code(err) != "resource_not_found" {
			t.Fatal("wrong owner obtained a current proof", err)
		}
		if _, err := f.admins[1].Exec(ctx, `DELETE FROM app.collection_members WHERE collection_id=$1 AND user_id=$2`, album, f.actor); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if _, err := f.admins[1].Exec(context.Background(), `INSERT INTO app.collection_members(collection_id,user_id,role) VALUES($1,$2,'editor')`, album, f.actor); err != nil {
				t.Error(err)
			}
		})
		if access, err := repository.AuthorizeUpload(ctx, f.fresh(), f.b, admitted.ID, true); fault.Code(err) != "resource_not_found" || access.Fence.AssetID != "" {
			t.Fatal("revoked editor retained a mutable upload capability", access, err)
		}
	})
	t.Run("swapped_valid_Media_receipt_cannot_bind_a_different_upload", func(t *testing.T) {
		first, second := start(t, f.b, f.b, memoryID), start(t, f.b, f.b, memoryID)
		other, err := repository.UploadPreparation(ctx, f.b, second.ID)
		if err != nil {
			t.Fatal(err)
		}
		port, err := repository.ForOwner(f.b)
		if err != nil {
			t.Fatal(err)
		}
		coordinator := uploads.Coordinator{Repository: port, Media: mediaPreparation(func(context.Context, wire.Preparation) (wire.Prepared, error) {
			return wire.Prepared{Fence: other.Preparation.Fence, RequestHash: other.Preparation.RequestHash}, nil
		})}
		if err = coordinator.Once(ctx, first.ID); fault.Code(err) != "state_conflict" {
			t.Fatal("coordinator accepted a response for another valid upload", err)
		}
		for _, id := range []string{first.ID, second.ID} {
			work, err := repository.UploadPreparation(ctx, f.b, id)
			if err != nil || work.State != "PENDING" {
				t.Fatal("swapped receipt changed either upload", id, work.State, err)
			}
		}
	})
	t.Run("definitive_refusal_after_unknown_outcome_compensates_exactly_once", func(t *testing.T) {
		out := start(t, f.b, f.b, memoryID)
		port, err := repository.ForOwner(f.b)
		if err != nil {
			t.Fatal(err)
		}
		calls := 0
		coordinator := uploads.Coordinator{Repository: port, Media: mediaPreparation(func(context.Context, wire.Preparation) (wire.Prepared, error) {
			calls++
			if calls == 1 {
				return wire.Prepared{}, errors.New("reservation response lost")
			}
			return wire.Prepared{}, fault.New("quota_exceeded")
		})}
		if err = coordinator.Once(ctx, out.ID); err == nil {
			t.Fatal("unknown response was swallowed")
		}
		if err = coordinator.Once(ctx, out.ID); err != nil {
			t.Fatal(err)
		}
		if _, err = coordinator.Result(ctx, out.ID, f.b); fault.Code(err) != "quota_exceeded" {
			t.Fatal("terminal refusal lost its cause", err)
		}
		work, err := repository.UploadPreparation(ctx, f.b, out.ID)
		if err != nil || work.State != "REJECTED" {
			t.Fatal(work, err)
		}
		if err = coordinator.Once(ctx, out.ID); err != nil || calls != 2 {
			t.Fatal("terminal refusal called Media again", calls, err)
		}
		var count int
		if err = f.admins[1].QueryRow(ctx, `SELECT count(*) FROM app.attachment_actions WHERE asset_id=$1 AND kind='CANCEL_UPLOAD'`, work.Preparation.Fence.AssetID).Scan(&count); err != nil || count != 1 {
			t.Fatal("uncertain reservation was not compensated exactly once", count, err)
		}
	})
	t.Run("missing_Identity_and_unprovisioned_owner_cannot_finish_a_binding", func(t *testing.T) {
		out := start(t, f.b, f.b, memoryID)
		work, err := repository.UploadPreparation(ctx, f.b, out.ID)
		if err != nil {
			t.Fatal(err)
		}
		receipt := wire.Prepared{Fence: work.Preparation.Fence, RequestHash: work.Preparation.RequestHash}
		directory.fail = f.b
		if err = repository.CompleteUploadBinding(ctx, receipt); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("unavailable owner authority became a successful binding", err)
		}
		directory.fail = ""
		directory.inner.mu.Lock()
		status := directory.inner.statuses[f.b]
		t.Cleanup(func() {
			directory.inner.mu.Lock()
			directory.inner.statuses[f.b] = status
			directory.inner.mu.Unlock()
		})
		notReady := status
		notReady.Provisioned = false
		directory.inner.statuses[f.b] = notReady
		directory.inner.mu.Unlock()
		if err = repository.CompleteUploadBinding(ctx, receipt); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("unprovisioned owner bound an upload", err)
		}
		directory.inner.mu.Lock()
		directory.inner.statuses[f.b] = status
		directory.inner.mu.Unlock()
		if err = repository.CompleteUploadBinding(ctx, receipt); err != nil {
			t.Fatal("same reservation could not resume after authority recovery", err)
		}
	})
	t.Run("cancelled_requests_never_expose_partial_work_or_authorization", func(t *testing.T) {
		cancelled, stop := context.WithCancel(ctx)
		stop()
		if work, err := repository.UploadPreparation(cancelled, f.b, admitted.ID); fault.Code(err) != "dependency_unavailable" || work.Preparation.Fence.AssetID != "" {
			t.Fatal("cancelled preparation read returned data", work, err)
		}
		if proof, err := repository.ProveUploadPreparation(cancelled, f.b, admitted.ID); fault.Code(err) != "dependency_unavailable" || proof.Fence.AssetID != "" {
			t.Fatal("cancelled proof returned data", proof, err)
		}
		if access, err := repository.AuthorizeUpload(cancelled, f.fresh(), f.b, admitted.ID, true); fault.Code(err) != "dependency_unavailable" || access.Fence.AssetID != "" {
			t.Fatal("cancelled authorization returned a capability", access, err)
		}
	})
	t.Run("permanent_attachment_limit_decision_survives_later_free_space", func(t *testing.T) {
		created, err := commands.CreateMemory(ctx, actorSnapshot(f, f.b), f.b,
			ownerMutation(f.b, "POST /api/v1/memories"), createInput("Upload capacity fixture"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.admins[1].Exec(ctx, `INSERT INTO app.attachment_slots
    (id,owner_id,memory_id,upload_session_id,kind,display_name,position,memory_generation,owner_generation,request_hash)
    SELECT gen_random_uuid(),$1,$2,gen_random_uuid(),'IMAGE','Capacity fixture',i,1,1,decode(repeat('00',32),'hex')
    FROM generate_series(1,1000) AS i`, f.b, created.ID); err != nil {
			t.Fatal(err)
		}
		command := ownerMutation(f.b, "POST /api/v1/memories/"+created.ID+"/uploads")
		if _, err = commands.StartUpload(ctx, actorSnapshot(f, f.b), f.b, command, created.ID, nativeUploadInput(), 1<<30); fault.Code(err) != "media_limit_exceeded" {
			t.Fatal("terminal business refusal was scheduled as an unknown outcome", err)
		}
		if _, err = f.admins[1].Exec(ctx, `DELETE FROM app.attachment_slots WHERE memory_id=$1 AND display_name='Capacity fixture'`, created.ID); err != nil {
			t.Fatal(err)
		}
		if _, err = commands.StartUpload(ctx, actorSnapshot(f, f.b), f.b, command, created.ID, nativeUploadInput(), 1<<30); fault.Code(err) != "media_limit_exceeded" {
			t.Fatal("retained API decision silently changed after space was released", err)
		}
		var count int
		if err = f.admins[1].QueryRow(ctx, `SELECT count(*) FROM app.upload_sagas WHERE preparation->'fence'->>'memory_id'=$1`, created.ID).Scan(&count); err != nil || count != 0 {
			t.Fatal("rejected command left an upload saga", count, err)
		}
	})
	t.Run("fresh_RPC_cannot_override_a_newer_local_tombstone", func(t *testing.T) {
		out := start(t, f.hidden, f.hidden, f.records[f.hidden][0])
		work, err := repository.UploadPreparation(ctx, f.hidden, out.ID)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.admins[0].Exec(ctx, `UPDATE app.subjects SET state='DELETED',generation=2,version=2,tombstoned=true WHERE id=$1`, f.hidden); err != nil {
			t.Fatal(err)
		}
		if proof, err := repository.ProveUploadPreparation(ctx, f.hidden, out.ID); fault.Code(err) != "state_conflict" || proof.Fence.AssetID != "" {
			t.Fatal("older fresh RPC revived a tombstoned local owner", proof, err)
		}
		if err = repository.CompleteUploadBinding(ctx, wire.Prepared{Fence: work.Preparation.Fence, RequestHash: work.Preparation.RequestHash}); err != nil {
			t.Fatal(err)
		}
		ended, err := repository.UploadPreparation(ctx, f.hidden, out.ID)
		if err != nil || ended.State != "CANCELLED" {
			t.Fatal("late binding crossed a durable owner tombstone", ended.State, err)
		}
	})
	t.Run("required_owner_fence_and_foreign_album_graph_fail_closed", func(t *testing.T) {
		route, _ := f.catalog.Owner(f.b)
		if _, err := f.admins[1].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		if work, err := repository.UploadPreparation(ctx, f.b, admitted.ID); fault.Code(err) != "dependency_unavailable" || work.Preparation.Fence.AssetID != "" {
			t.Fatal("fenced primary returned a partial preparation", work, err)
		}
		if _, err := f.admins[1].Exec(ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		foreign := uuid.NewString()
		if _, err := f.admins[1].Exec(ctx, `INSERT INTO app.collections(id,owner_id,title,collaborative,share_with_friends)
    VALUES($1,$2,'Historical foreign album',true,true)`, foreign, f.a); err != nil {
			t.Fatal(err)
		}
		if _, err := f.admins[1].Exec(ctx, `INSERT INTO app.collection_memories(collection_id,memory_id,owner_id,position) VALUES($1,$2,$3,1)`, foreign, memoryID, f.b); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if _, err := f.admins[1].Exec(context.Background(), `DELETE FROM app.collection_memories WHERE collection_id=$1`, foreign); err != nil {
				t.Error(err)
			}
			if _, err := f.admins[1].Exec(context.Background(), `DELETE FROM app.collections WHERE id=$1`, foreign); err != nil {
				t.Error(err)
			}
		})
		if _, err := commands.StartUpload(ctx, f.fresh(), f.b, ownerMutation(f.actor, "POST /api/v1/memories/"+memoryID+"/uploads"), memoryID, nativeUploadInput(), 1<<30); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("foreign legacy graph admitted a routed mutation", err)
		}
		if proof, err := repository.ProveUploadPreparation(ctx, f.b, admitted.ID); fault.Code(err) != "dependency_unavailable" || proof.Fence.AssetID != "" {
			t.Fatal("foreign legacy graph issued a physical preparation proof", proof, err)
		}
	})
	// A committed target admission must finish even while its contributor's
	// primary is unavailable. The continuation needs only the target owner.
	pending := start(t, f.actor, f.b, memoryID)
	work, err := repository.UploadPreparation(ctx, f.b, pending.ID)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(work.Preparation)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.admins[1].Exec(ctx, `CREATE TABLE app.upload_fixture(preparation jsonb NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err = f.admins[1].Exec(ctx, `INSERT INTO app.upload_fixture VALUES($1)`, encoded); err != nil {
		t.Fatal(err)
	}
}

func TestUploadsWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_memories_uploads")
	_, router := memoryReadRouterWithLimit(t, fixture, 1, 1)
	db, err := pgx.Connect(t.Context(), fixture.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	owner := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	status := identity.AccountStatus{ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1,
		Provisioned: true, Handle: "healthy_upload", DisplayName: "Healthy owner", Avatar: "planet-sage"}
	directory := &socialDirectory{inner: &commandDirectory{statuses: map[string]identity.AccountStatus{owner: status}}, admins: []*pgx.Conn{db}}
	source := access.Service{Directory: directory, Relations: noCommandRelations{}}
	commands, err := postgres.NewRoutedCommands(router, source, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	repository, err := postgres.NewRoutedUploads(router, directory)
	if err != nil {
		t.Fatal(err)
	}
	var preparation []byte
	if err = db.QueryRow(t.Context(), `SELECT preparation FROM app.upload_fixture`).Scan(&preparation); err != nil {
		t.Fatal(err)
	}
	var previous wire.Preparation
	if err = json.Unmarshal(preparation, &previous); err != nil {
		t.Fatal(err)
	}
	snapshot := access.Snapshot{Actor: owner, CheckedAt: time.Now(), Statuses: []identity.AccountStatus{status}}
	started := time.Now()
	out, err := commands.StartUpload(t.Context(), snapshot, owner, ownerMutation(owner, "POST /api/v1/memories/"+previous.Fence.MemoryID+"/uploads"), previous.Fence.MemoryID, nativeUploadInput(), 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	port, err := repository.ForOwner(owner)
	if err != nil {
		t.Fatal(err)
	}
	coordinator := uploads.Coordinator{Repository: port, Media: mediaPreparation(func(ctx context.Context, input wire.Preparation) (wire.Prepared, error) {
		proof, err := repository.ProveUploadPreparation(ctx, owner, input.Fence.UploadID)
		if err != nil || proof.Fence != input.Fence {
			return wire.Prepared{}, errors.New("healthy owner could not prove an admitted upload")
		}
		return wire.Prepared{Fence: input.Fence, RequestHash: input.RequestHash}, nil
	})}
	if err = coordinator.Once(t.Context(), previous.Fence.UploadID); err != nil {
		t.Fatal("target could not finish the paused contributor's accepted upload", err)
	}
	continued, err := repository.UploadPreparation(t.Context(), owner, previous.Fence.UploadID)
	if err != nil || continued.State != "BOUND" {
		t.Fatal("cross-owner continuation did not commit on the healthy primary", continued.State, err)
	}
	if err = coordinator.Once(t.Context(), out.ID); err != nil {
		t.Fatal(err)
	}
	access, err := repository.AuthorizeUpload(t.Context(), snapshot, owner, out.ID, true)
	if err != nil || !access.Mutable {
		t.Fatal("healthy owner depended on the paused primary", access, err)
	}
	t.Logf("Healthy B completed the paused contributor's accepted upload and admitted, prepared, bound and authorized a new upload in %s", time.Since(started))
}
