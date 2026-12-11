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

	wire "memoryplanet/contracts/attachments"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/attachment"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

func actionReceipt(a wire.Action, state string) wire.ActionReceipt {
	raw, _ := json.Marshal(a)
	return wire.ActionReceipt{ID: a.ID, ActionHash: privacy.HexHash(raw), State: state}
}

// This fixture proves the logical gate; a real multi-region journal deployment
// is verified separately. Only the exact existing envelope hash is acknowledged.
func acknowledgeActionJournal(t *testing.T, db *pgx.Conn, id string) {
	t.Helper()
	tag, err := db.Exec(t.Context(), `UPDATE app.privacy_intents SET state='DURABLE',journal_reference=envelope_hash,acknowledged_at=now()
        WHERE id=(SELECT privacy_intent_id FROM app.attachment_actions WHERE id=$1)`, id)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatal("fixture journal acknowledgement", err)
	}
}

func TestRoutedAttachmentActions(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_actions")
	prepareCommandOwners(t, f)
	_, router := memoryReadRouterWithLimit(t, f.source, 1, 1)
	directory := &socialDirectory{inner: commandAuthority(f), admins: f.admins}
	commands, err := postgres.NewRoutedCommands(router, access.Service{Directory: directory, Relations: noCommandRelations{}}, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	logical, err := postgres.NewRoutedAttachments(router)
	if err != nil {
		t.Fatal(err)
	}
	repository, err := postgres.NewRoutedAttachmentActions(router, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	ctx, db := t.Context(), f.admins[1]
	detach := func(t *testing.T, owner string, index int) (string, wire.Result) {
		t.Helper()
		result := readyMaterial(t, f, logical, owner, f.records[owner][index])
		primary := f.admins[0]
		if owner == f.b {
			primary = db
		}
		asset := result.Fence.AssetID
		if _, err := commands.DeleteMedia(ctx, actorSnapshot(f, owner), owner,
			ownerMutation(owner, "DELETE /api/v1/media/"+asset), asset, materialVersion(t, primary, asset)); err != nil {
			t.Fatal(err)
		}
		var id string
		if err := primary.QueryRow(ctx, `SELECT id::text FROM app.attachment_actions WHERE asset_id=$1 AND kind='DETACH'`, asset).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id, result
	}
	pendingUpload := func(t *testing.T, index int) wire.Action {
		t.Helper()
		receipt, err := logical.ReserveAttachment(ctx, actorSnapshot(f, f.b), routedReservation(f.b, f.records[f.b][index], f.source.Epoch))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = logical.BindAttachment(ctx, actorSnapshot(f, f.b), receipt.Fence); err != nil {
			t.Fatal(err)
		}
		return wire.Action{ID: uuid.NewString(), Kind: "CANCEL_UPLOAD", Fence: receipt.Fence}
	}
	var first wire.Action

	t.Run("destructive_action_requires_its_exact_owner_journal_acknowledgement", func(t *testing.T) {
		id, result := detach(t, f.b, 0)
		if out, err := repository.AttachmentAction(ctx, f.b, id); fault.Code(err) != "resource_not_found" || out.ID != "" {
			t.Fatal("pending journal authorized deletion", out, err)
		}
		var intentID string
		if err = db.QueryRow(ctx, `SELECT privacy_intent_id::text FROM app.attachment_actions WHERE id=$1`, id).Scan(&intentID); err != nil {
			t.Fatal(err)
		}
		if _, err = db.Exec(ctx, `UPDATE app.attachment_actions SET privacy_intent_id=NULL WHERE id=$1`, id); err != nil {
			t.Fatal(err)
		}
		if out, err := repository.AttachmentAction(ctx, f.b, id); fault.Code(err) != "resource_not_found" || out.ID != "" {
			t.Fatal("missing journal decision authorized published attachment deletion", out, err)
		}
		if _, err = db.Exec(ctx, `UPDATE app.attachment_actions SET privacy_intent_id=$2 WHERE id=$1`, id, intentID); err != nil {
			t.Fatal(err)
		}
		acknowledgeActionJournal(t, db, id)
		first, err = repository.AttachmentAction(ctx, f.b, id)
		if err != nil || first.Kind != "DETACH" || first.Fence != result.Fence || first.ManifestID != result.Descriptor.ManifestID {
			t.Fatal(first, err)
		}
		if _, err = db.Exec(ctx, `UPDATE app.privacy_intents SET owner_id=$2 WHERE id=(SELECT privacy_intent_id FROM app.attachment_actions WHERE id=$1)`, id, f.a); err != nil {
			t.Fatal(err)
		}
		if out, err := repository.AttachmentAction(ctx, f.b, id); fault.Code(err) != "resource_not_found" || out.ID != "" {
			t.Fatal("another owner's journal decision authorized deletion", out, err)
		}
		if _, err = db.Exec(ctx, `UPDATE app.privacy_intents SET owner_id=$2 WHERE id=(SELECT privacy_intent_id FROM app.attachment_actions WHERE id=$1)`, id, f.b); err != nil {
			t.Fatal(err)
		}
		var originalHash string
		if err = db.QueryRow(ctx, `SELECT envelope_hash FROM app.privacy_intents WHERE id=(SELECT privacy_intent_id FROM app.attachment_actions WHERE id=$1)`, id).Scan(&originalHash); err != nil {
			t.Fatal(err)
		}
		if _, err = db.Exec(ctx, `UPDATE app.privacy_intents SET envelope_hash='',journal_reference='' WHERE id=(SELECT privacy_intent_id FROM app.attachment_actions WHERE id=$1)`, id); err != nil {
			t.Fatal(err)
		}
		if _, err = repository.AttachmentAction(ctx, f.b, id); fault.Code(err) != "resource_not_found" {
			t.Fatal("empty matching hashes authorized deletion", err)
		}
		if _, err = db.Exec(ctx, `UPDATE app.privacy_intents SET envelope_hash=$2 WHERE id=(SELECT privacy_intent_id FROM app.attachment_actions WHERE id=$1)`, id, originalHash); err != nil {
			t.Fatal(err)
		}
		if _, err = db.Exec(ctx, `UPDATE app.privacy_intents SET journal_reference=repeat('a',64) WHERE id=(SELECT privacy_intent_id FROM app.attachment_actions WHERE id=$1)`, id); err != nil {
			t.Fatal(err)
		}
		if _, err = repository.AttachmentAction(ctx, f.b, id); fault.Code(err) != "resource_not_found" {
			t.Fatal("mismatched journal hash authorized deletion", err)
		}
		acknowledgeActionJournal(t, db, id)
	})

	t.Run("same_primary_owner_hint_cannot_fetch_or_acknowledge_foreign_rows", func(t *testing.T) {
		id, _ := detach(t, f.actor, 0)
		acknowledgeActionJournal(t, f.admins[0], id)
		action, err := repository.AttachmentAction(ctx, f.actor, id)
		if err != nil {
			t.Fatal(err)
		}
		if out, err := repository.AttachmentAction(ctx, f.a, id); fault.Code(err) != "resource_not_found" || out.ID != "" {
			t.Fatal("same-primary owner substitution returned an instruction", out, err)
		}
		if err := repository.AcknowledgeAttachmentAction(ctx, f.a, actionReceipt(action, "COMPLETE")); fault.Code(err) != "resource_not_found" {
			t.Fatal("foreign receipt accepted", err)
		}
		reserved, err := logical.ReserveAttachment(ctx, actorSnapshot(f, f.actor), routedReservation(f.actor, f.records[f.actor][1], f.source.Epoch))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = logical.BindAttachment(ctx, actorSnapshot(f, f.actor), reserved.Fence); err != nil {
			t.Fatal(err)
		}
		forged := wire.Action{ID: uuid.NewString(), Kind: "CANCEL_UPLOAD", Fence: reserved.Fence}
		forged.Fence.OwnerID = f.a
		if _, err := repository.CloseCancelledUpload(ctx, forged); fault.Code(err) != "resource_not_found" {
			t.Fatal("same-primary wrong owner closed a retained upload", err)
		}
	})

	t.Run("reprocess_has_one_generation_bound_instruction_without_destructive_journal", func(t *testing.T) {
		result := readyMaterial(t, f, logical, f.b, f.records[f.b][2])
		asset := result.Fence.AssetID
		if _, err := commands.ReprocessMedia(ctx, actorSnapshot(f, f.b), f.b,
			ownerMutation(f.b, "POST /api/v1/media/"+asset+"/reprocess"), asset, materialVersion(t, db, asset)); err != nil {
			t.Fatal(err)
		}
		var id string
		if err := db.QueryRow(ctx, `SELECT id::text FROM app.attachment_actions WHERE asset_id=$1 AND kind='REPROCESS'`, asset).Scan(&id); err != nil {
			t.Fatal(err)
		}
		action, err := repository.AttachmentAction(ctx, f.b, id)
		if err != nil || action.Fence != result.Fence || action.NextGeneration != result.Fence.AssetGeneration+1 || action.ManifestID != result.Descriptor.ManifestID {
			t.Fatal(action, err)
		}
	})

	t.Run("cancellation_is_durable_deduplicated_and_fences_late_ready", func(t *testing.T) {
		input := pendingUpload(t, 3)
		for range 2 {
			out, err := repository.CloseCancelledUpload(ctx, input)
			if err != nil || out != input {
				t.Fatal(out, err)
			}
		}
		competing := input
		competing.ID = uuid.NewString()
		actual, err := repository.CloseCancelledUpload(ctx, competing)
		if err != nil || actual != input {
			t.Fatal("equivalent cancellation duplicated", actual, err)
		}
		changed := input
		changed.Reason = "EXPIRED"
		if _, err = repository.CloseCancelledUpload(ctx, changed); fault.Code(err) != "idempotency_conflict" {
			t.Fatal("changed cancellation under the same ID", err)
		}
		if _, err = repository.AttachmentAction(ctx, f.b, input.ID); fault.Code(err) != "resource_not_found" {
			t.Fatal("cancellation authorized physical cleanup before journal", err)
		}
		late, err := logical.ApplyAttachment(ctx, readyResult(input.Fence), commandAuthority(f).statuses[f.b])
		if err != nil || !late.Terminal || late.State != "CANCELLED" {
			t.Fatal("late READY reopened a cancelled upload", late, err)
		}
		var actions, intents int
		if err = db.QueryRow(ctx, `SELECT count(*),count(DISTINCT privacy_intent_id) FROM app.attachment_actions WHERE asset_id=$1`, input.Fence.AssetID).Scan(&actions, &intents); err != nil || actions != 1 || intents != 1 {
			t.Fatal(actions, intents, err)
		}
		acknowledgeActionJournal(t, db, input.ID)
		if out, err := repository.AttachmentAction(ctx, f.b, input.ID); err != nil || out != input {
			t.Fatal(out, err)
		}
	})

	t.Run("expiration_keeps_a_failed_placeholder_without_reactivating_old_results", func(t *testing.T) {
		input := pendingUpload(t, 4)
		input.Reason = "EXPIRED"
		if _, err := repository.CloseCancelledUpload(ctx, input); err != nil {
			t.Fatal(err)
		}
		late, err := logical.ApplyAttachment(ctx, readyResult(input.Fence), commandAuthority(f).statuses[f.b])
		if err != nil || !late.Terminal || late.State != "FAILED" {
			t.Fatal(late, err)
		}
		out, err := logical.InspectAttachment(ctx, actorSnapshot(f, f.b), f.b, input.Fence.AssetID)
		if err != nil || out.State != "FAILED" || out.FailureCode == nil || *out.FailureCode != "upload_expired_or_cancelled" {
			t.Fatal(out, err)
		}
	})

	t.Run("receipts_progress_monotonically_and_reject_a_conflicting_terminal_state", func(t *testing.T) {
		wrong := actionReceipt(first, "ACCEPTED")
		wrong.ActionHash = strings.Repeat("a", 64)
		if err := repository.AcknowledgeAttachmentAction(ctx, f.b, wrong); fault.Code(err) != "state_conflict" {
			t.Fatal("wrong command hash acknowledged", err)
		}
		for _, state := range []string{"ACCEPTED", "COMPLETE", "COMPLETE", "ACCEPTED"} {
			if err := repository.AcknowledgeAttachmentAction(ctx, f.b, actionReceipt(first, state)); err != nil {
				t.Fatal(state, err)
			}
		}
		if _, err := db.Exec(ctx, `UPDATE app.attachment_actions SET receipt=jsonb_set(receipt,'{id}',to_jsonb($2::text)) WHERE id=$1`, first.ID, uuid.NewString()); err != nil {
			t.Fatal(err)
		}
		if err := repository.AcknowledgeAttachmentAction(ctx, f.b, actionReceipt(first, "ACCEPTED")); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("corrupted retained receipt ID was accepted", err)
		}
		restored, _ := json.Marshal(actionReceipt(first, "COMPLETE"))
		if _, err := db.Exec(ctx, `UPDATE app.attachment_actions SET receipt=$2 WHERE id=$1`, first.ID, restored); err != nil {
			t.Fatal(err)
		}
		if err := repository.AcknowledgeAttachmentAction(ctx, f.b, actionReceipt(first, "OBSOLETE")); fault.Code(err) != "state_conflict" {
			t.Fatal("conflicting terminal result accepted", err)
		}
		var state, saved string
		if err := db.QueryRow(ctx, `SELECT a.state,c.receipt->>'state' FROM app.attachment_slots a JOIN app.attachment_actions c ON c.asset_id=a.id WHERE c.id=$1`, first.ID).Scan(&state, &saved); err != nil || state != "PURGED" || saved != "COMPLETE" {
			t.Fatal(state, saved, err)
		}
	})

	t.Run("failed_receipt_commit_rolls_back_both_ledger_and_logical_cleanup", func(t *testing.T) {
		id, result := detach(t, f.b, 5)
		acknowledgeActionJournal(t, db, id)
		action, err := repository.AttachmentAction(ctx, f.b, id)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.Exec(ctx, `CREATE FUNCTION app.fixture_action_commit() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN
            RAISE EXCEPTION 'fixture action commit unavailable' USING ERRCODE='40001';END;$$;
            CREATE TRIGGER fixture_action_commit BEFORE UPDATE ON app.attachment_slots FOR EACH ROW EXECUTE FUNCTION app.fixture_action_commit()`); err != nil {
			t.Fatal(err)
		}
		err = repository.AcknowledgeAttachmentAction(ctx, f.b, actionReceipt(action, "COMPLETE"))
		if _, dropErr := db.Exec(ctx, `DROP TRIGGER fixture_action_commit ON app.attachment_slots;DROP FUNCTION app.fixture_action_commit()`); dropErr != nil {
			t.Fatal(dropErr)
		}
		if fault.Code(err) != "dependency_unavailable" {
			t.Fatal(err)
		}
		var state string
		var noReceipt bool
		if err = db.QueryRow(ctx, `SELECT a.state,c.receipt IS NULL FROM app.attachment_slots a JOIN app.attachment_actions c ON c.asset_id=a.id WHERE c.id=$1`, id).Scan(&state, &noReceipt); err != nil || state != "PURGING" || !noReceipt {
			t.Fatal("receipt survived rollback", state, noReceipt, err)
		}
		if err = repository.AcknowledgeAttachmentAction(ctx, f.b, actionReceipt(action, "COMPLETE")); err != nil {
			t.Fatal(err)
		}
		if materialVersion(t, db, result.Fence.AssetID) < 1 {
			t.Fatal("invalid attachment")
		}
	})

	t.Run("corrupt_lineage_and_stale_epoch_cannot_be_issued_as_commands", func(t *testing.T) {
		id, result := detach(t, f.b, 6)
		acknowledgeActionJournal(t, db, id)
		fence, _ := json.Marshal(result.Fence)
		if _, err := db.Exec(ctx, `UPDATE app.attachment_actions SET fence=jsonb_set(fence,'{memory_id}',to_jsonb($2::text)) WHERE id=$1`, id, f.records[f.b][7]); err != nil {
			t.Fatal(err)
		}
		if out, err := repository.AttachmentAction(ctx, f.b, id); fault.Code(err) != "dependency_unavailable" || out.ID != "" {
			t.Fatal("corrupt memory binding issued", out, err)
		}
		if _, err := db.Exec(ctx, `UPDATE app.attachment_actions SET fence=$2 WHERE id=$1`, id, fence); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `UPDATE app.attachment_actions SET fence=jsonb_set(fence,'{recovery_epoch}',to_jsonb($2::text)) WHERE id=$1`, id, uuid.NewString()); err != nil {
			t.Fatal(err)
		}
		if out, err := repository.AttachmentAction(ctx, f.b, id); fault.Code(err) != "dependency_unavailable" || out.ID != "" {
			t.Fatal("old epoch issued a command", out, err)
		}
		if _, err := db.Exec(ctx, `UPDATE app.attachment_actions SET fence=$2 WHERE id=$1`, id, fence); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `UPDATE app.attachment_slots SET upload_session_id=NULL WHERE id=$1`, result.Fence.AssetID); err != nil {
			t.Fatal(err)
		}
		if out, err := repository.AttachmentAction(ctx, f.b, id); fault.Code(err) != "dependency_unavailable" || out.ID != "" {
			t.Fatal("missing upload lineage issued a command", out, err)
		}
		if _, err := db.Exec(ctx, `UPDATE app.attachment_slots SET upload_session_id=$2 WHERE id=$1`, result.Fence.AssetID, result.Fence.UploadID); err != nil {
			t.Fatal(err)
		}
		cancelled, stop := context.WithCancel(ctx)
		stop()
		if out, err := repository.AttachmentAction(cancelled, f.b, id); fault.Code(err) != "dependency_unavailable" || out.ID != "" {
			t.Fatal(out, err)
		}
		route, _ := f.catalog.Owner(f.b)
		if _, err := db.Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		if out, err := repository.AttachmentAction(ctx, f.b, id); fault.Code(err) != "dependency_unavailable" || out.ID != "" {
			t.Fatal("fenced primary issued a command", out, err)
		}
		if err := repository.AcknowledgeAttachmentAction(ctx, f.b, wire.ActionReceipt{ID: id, ActionHash: strings.Repeat("a", 64), State: "COMPLETE"}); fault.Code(err) != "dependency_unavailable" {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("mTLS_delivery_checks_the_exact_action_before_acknowledging", func(t *testing.T) {
		id, result := detach(t, f.b, 8)
		acknowledgeActionJournal(t, db, id)
		expected, err := repository.AttachmentAction(ctx, f.b, id)
		if err != nil {
			t.Fatal(err)
		}
		otherID, _ := detach(t, f.b, 11)
		acknowledgeActionJournal(t, db, otherID)
		other, err := repository.AttachmentAction(ctx, f.b, otherID)
		if err != nil {
			t.Fatal(err)
		}
		pools := routedObserverPools(t, f.source.Nodes)
		var mu sync.Mutex
		mode := "swapped"
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			for _, pool := range pools {
				var open int
				if err := pool.QueryRow(r.Context(), `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database()
                    AND usename='mp_memories_runtime' AND xact_start IS NOT NULL`).Scan(&open); err != nil || open != 0 {
					http.Error(w, "SQL root held during Media call", 500)
					return
				}
			}
			var action wire.Action
			if r.Method != "PUT" || r.URL.Path != "/internal/v1/attachment-actions/"+id || json.NewDecoder(r.Body).Decode(&action) != nil || action != expected {
				http.Error(w, "wrong immutable command", 400)
				return
			}
			mu.Lock()
			current := mode
			mu.Unlock()
			if current == "unavailable" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(503)
				_, _ = w.Write([]byte(`{"code":"dependency_unavailable"}`))
				return
			}
			receipt := actionReceipt(expected, "ACCEPTED")
			if current == "swapped" {
				receipt = actionReceipt(other, "COMPLETE")
			}
			if current == "complete" {
				receipt.State = "COMPLETE"
			}
			_ = servicehttp.JSON(w, 200, receipt)
		})
		server := httptest.NewUnstartedServer(identitytls.Permit(handler, "memories"))
		server.TLS, err = identitytls.Server(indexTLSFiles("media"))
		if err != nil {
			t.Fatal(err)
		}
		server.StartTLS()
		t.Cleanup(server.Close)
		transport, err := identitytls.Client(indexTLSFiles("memories"), "media")
		if err != nil {
			t.Fatal(err)
		}
		client := servicehttp.Client(transport)
		t.Cleanup(client.CloseIdleConnections)
		port, err := repository.ForOwner(f.b)
		if err != nil {
			t.Fatal(err)
		}
		coordinator := attachment.ActionCoordinator{Repository: port, Media: attachment.HTTPActions{RPC: servicehttp.RPC{HTTP: client, Endpoint: server.URL}}}
		if err = coordinator.Once(ctx, id); fault.Code(err) != "state_conflict" {
			t.Fatal("swapped receipt accepted", err)
		}
		var absent, otherAbsent bool
		if err = db.QueryRow(ctx, `SELECT (SELECT receipt IS NULL FROM app.attachment_actions WHERE id=$1),
            (SELECT receipt IS NULL FROM app.attachment_actions WHERE id=$2)`, id, otherID).Scan(&absent, &otherAbsent); err != nil || !absent || !otherAbsent {
			t.Fatal("swapped valid response changed either ledger", absent, otherAbsent, err)
		}
		mu.Lock()
		mode = "unavailable"
		mu.Unlock()
		if err = coordinator.Once(ctx, id); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("temporary Media failure acknowledged", err)
		}
		mu.Lock()
		mode = "accepted"
		mu.Unlock()
		if err = coordinator.Once(ctx, id); err != nil {
			t.Fatal(err)
		}
		restarted, err := postgres.NewRoutedAttachmentActions(router, memoryReadKeys())
		if err != nil {
			t.Fatal(err)
		}
		coordinator.Repository, err = restarted.ForOwner(f.b)
		if err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		mode = "complete"
		mu.Unlock()
		if err = coordinator.Once(ctx, id); err != nil {
			t.Fatal(err)
		}
		var state string
		if err = db.QueryRow(ctx, `SELECT state FROM app.attachment_slots WHERE id=$1`, result.Fence.AssetID).Scan(&state); err != nil || state != "PURGED" {
			t.Fatal(state, err)
		}
	})

	id, _ := detach(t, f.b, 9)
	acknowledgeActionJournal(t, db, id)
	prepared, err := repository.AttachmentAction(ctx, f.b, id)
	if err != nil {
		t.Fatal(err)
	}
	cancel := pendingUpload(t, 10)
	encoded, _ := json.Marshal(prepared)
	cancellation, _ := json.Marshal(cancel)
	if _, err = db.Exec(ctx, `CREATE TABLE app.action_fixture(action jsonb NOT NULL,cancellation jsonb NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(ctx, `INSERT INTO app.action_fixture VALUES($1,$2)`, encoded, cancellation); err != nil {
		t.Fatal(err)
	}
}

func TestActionsWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_memories_actions")
	_, router := memoryReadRouterWithLimit(t, fixture, 1, 1)
	db, err := pgx.Connect(t.Context(), fixture.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	repository, err := postgres.NewRoutedAttachmentActions(router, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	owner := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	var raw, cancelled []byte
	if err = db.QueryRow(t.Context(), `SELECT action,cancellation FROM app.action_fixture`).Scan(&raw, &cancelled); err != nil {
		t.Fatal(err)
	}
	var action, cancellation wire.Action
	if err = json.Unmarshal(raw, &action); err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(cancelled, &cancellation); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	if out, err := repository.AttachmentAction(t.Context(), owner, action.ID); err != nil || out != action {
		t.Fatal(out, err)
	}
	if err = repository.AcknowledgeAttachmentAction(t.Context(), owner, actionReceipt(action, "COMPLETE")); err != nil {
		t.Fatal(err)
	}
	if out, err := repository.CloseCancelledUpload(t.Context(), cancellation); err != nil || out != cancellation {
		t.Fatal(out, err)
	}
	acknowledgeActionJournal(t, db, cancellation.ID)
	if out, err := repository.AttachmentAction(t.Context(), owner, cancellation.ID); err != nil || out != cancellation {
		t.Fatal(out, err)
	}
	t.Logf("Healthy B completed action read/ACK and closed an upload with A physically paused in %s", time.Since(started))
}
