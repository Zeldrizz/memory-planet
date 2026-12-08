//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/testkit"
)

func expectOperation(t *testing.T, reads *postgres.RoutedReads, snapshot access.Snapshot, id, state string) {
	t.Helper()
	out, err := reads.PrivacyOperation(t.Context(), snapshot, id)
	if err != nil || len(out) != 4 || out["operation_id"] != id || out["owner"] != "memories" ||
		out["privacy_state"] != state || out["effective"] != true {
		t.Fatal("operation result", out, err)
	}
}

// Model damaged restored metadata, not a capability available to the runtime
// role. The production immutable trigger is restored before the reader runs.
func rewriteOperationProof(t *testing.T, db *pgx.Conn, workflow, operation string) func() {
	t.Helper()
	var original []byte
	if err := db.QueryRow(t.Context(), `SELECT outcome FROM app.owner_commands WHERE id=$1`, workflow).Scan(&original); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(t.Context(), `ALTER TABLE app.owner_commands DISABLE TRIGGER owner_command_binding`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(t.Context(), `UPDATE app.owner_commands
        SET outcome=jsonb_set(outcome,'{result,operation_id}',to_jsonb($2::text)) WHERE id=$1`, workflow, operation); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(t.Context(), `ALTER TABLE app.owner_commands ENABLE TRIGGER owner_command_binding`); err != nil {
		t.Fatal(err)
	}
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := db.Exec(ctx, `ALTER TABLE app.owner_commands DISABLE TRIGGER owner_command_binding`); err != nil {
			t.Error(err)
			return
		}
		if _, err := db.Exec(ctx, `UPDATE app.owner_commands SET outcome=$2 WHERE id=$1`, workflow, original); err != nil {
			t.Error(err)
		}
		if _, err := db.Exec(ctx, `ALTER TABLE app.owner_commands ENABLE TRIGGER owner_command_binding`); err != nil {
			t.Error(err)
		}
	}
}

func TestRoutedPrivacyOperations(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_operations")
	prepareCommandOwners(t, f)
	commands, err := postgres.NewRoutedCommands(f.router, access.Service{Directory: commandAuthority(f)}, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	createAlbum := func(title string) string {
		out, err := commands.CreateLibrary(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "POST /api/v1/collections"),
			library.Collection, library.Input{Title: title, Members: []library.Member{{UserID: f.actor, Role: "editor"}}})
		if err != nil {
			t.Fatal(err)
		}
		return out.ID
	}
	first, second := createAlbum("First metadata album"), createAlbum("Second metadata album")
	in := createInput("Cross-owner operation source")
	in.CollectionIDs = []string{first}
	record, err := commands.CreateMemory(ctx, f.fresh(), f.b, ownerMutation(f.actor, "POST /api/v1/memories"), in)
	if err != nil {
		t.Fatal(err)
	}
	link := ownerMutation(f.actor, "PUT /api/v1/collections/"+second+"/memories/"+record.ID)
	linked, err := commands.SetCollectionMemory(ctx, f.fresh(), f.b, link, second, record.ID, 1, true)
	if err != nil || linked.OperationID == "" {
		t.Fatal(linked, err)
	}
	workflow := ownerWorkflowID(t, f.admins[0], link)
	own := ownerMutation(f.actor, "PUT /api/v1/access-categories/"+f.categories[f.actor]+"/grants")
	ownResult, err := commands.ReplaceGrants(ctx, f.fresh(), f.actor, own, f.categories[f.actor], 1, nil)
	if err != nil || ownResult.OperationID == "" {
		t.Fatal(ownResult, err)
	}
	ownerCommand := ownerMutation(f.b, "PUT /api/v1/access-categories/"+f.categories[f.b]+"/grants")
	ownerResult, err := commands.ReplaceGrants(ctx, actorSnapshot(f, f.b), f.b, ownerCommand, f.categories[f.b], 1, nil)
	if err != nil || ownerResult.OperationID == "" {
		t.Fatal(ownerResult, err)
	}
	t.Run("requester_and_owner_keep_the_existing_status_contract", func(t *testing.T) {
		expectOperation(t, f.reads, f.fresh(), linked.OperationID, "APPLIED_PENDING_JOURNAL")
		expectOperation(t, f.reads, actorSnapshot(f, f.b), linked.OperationID, "APPLIED_PENDING_JOURNAL")
		expectOperation(t, f.reads, f.fresh(), ownResult.OperationID, "APPLIED_PENDING_JOURNAL")
	})
	t.Run("polling_does_not_take_an_execution_row_lock", func(t *testing.T) {
		tx, err := f.admins[0].Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(context.Background())
		var locked string
		if err := tx.QueryRow(ctx, `SELECT id::text FROM app.owner_commands WHERE id=$1 FOR UPDATE`, workflow).Scan(&locked); err != nil || locked != workflow {
			t.Fatal("could not hold the execution lock", locked, err)
		}
		expectOperation(t, f.reads, f.fresh(), linked.OperationID, "APPLIED_PENDING_JOURNAL")
	})
	t.Run("unknown_and_foreign_operations_do_not_fan_out", func(t *testing.T) {
		for _, id := range []string{uuid.NewString(), ownerResult.OperationID} {
			out, err := f.reads.PrivacyOperation(ctx, f.fresh(), id)
			if fault.Code(err) != "resource_not_found" || out != nil {
				t.Fatal("foreign operation became visible", out, err)
			}
		}
		out, err := f.reads.PrivacyOperation(ctx, actorSnapshot(f, f.a), linked.OperationID)
		if fault.Code(err) != "resource_not_found" || out != nil {
			t.Fatal("co-located stranger obtained metadata", out, err)
		}
	})
	t.Run("album_revocation_and_short_ledger_cleanup_do_not_erase_author_receipt", func(t *testing.T) {
		if _, err := f.admins[1].Exec(ctx, `DELETE FROM app.collection_members WHERE user_id=$1`, f.actor); err != nil {
			t.Fatal(err)
		}
		if _, err := f.reads.Memory(ctx, f.fresh(), f.b, record.ID); fault.Code(err) != "resource_not_found" {
			t.Fatal("album revocation did not hide the resource", err)
		}
		if _, err := f.admins[1].Exec(ctx, `DELETE FROM app.idempotency_records WHERE actor_id=$1
            AND safe_result->>'operation_id'=$2`, f.actor, linked.OperationID); err != nil {
			t.Fatal(err)
		}
		expectOperation(t, f.reads, f.fresh(), linked.OperationID, "APPLIED_PENDING_JOURNAL")
	})
	t.Run("same_primary_single_connection_and_direct_owned_intent", func(t *testing.T) {
		_, router := memoryReadRouterWithLimit(t, f.source, 1, 1)
		reads, err := postgres.NewRoutedReads(router)
		if err != nil {
			t.Fatal(err)
		}
		expectOperation(t, reads, f.fresh(), linked.OperationID, "APPLIED_PENDING_JOURNAL")
		expectOperation(t, reads, f.fresh(), ownResult.OperationID, "APPLIED_PENDING_JOURNAL")
		// An owned intent needs no cross-owner command to be discoverable.
		store := &postgres.Store{Pool: f.admins[1], Epoch: f.source.Epoch}
		var legacy string
		if err := store.WithRequest(ctx, actorSnapshot(f, f.b), func(scoped *postgres.Store) error {
			out, err := scoped.TransitionMemory(ctx, ownerMutation(f.b, "DELETE /api/v1/memories/"+f.records[f.b][0]), f.records[f.b][0], 1, "trash", memoryReadKeys())
			legacy = out.OperationID
			return err
		}); err != nil || legacy == "" {
			t.Fatal("legacy fixture", legacy, err)
		}
		expectOperation(t, reads, actorSnapshot(f, f.b), legacy, "APPLIED_PENDING_JOURNAL")
	})
	t.Run("a_fenced_target_never_returns_a_stale_local_result", func(t *testing.T) {
		route, _ := f.catalog.Owner(f.b)
		if _, err := f.admins[1].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		out, err := f.reads.PrivacyOperation(ctx, f.fresh(), linked.OperationID)
		for _, unknown := range []string{uuid.NewString(), ownerResult.OperationID} {
			unrelated, unknownErr := f.reads.PrivacyOperation(ctx, f.fresh(), unknown)
			if fault.Code(unknownErr) != "resource_not_found" || unrelated != nil {
				t.Error("an unknown operation depended on a foreign target", unrelated, unknownErr)
			}
		}
		if _, restoreErr := f.admins[1].Exec(ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, route.Bucket); restoreErr != nil {
			t.Fatal(restoreErr)
		}
		if fault.Code(err) != "dependency_unavailable" || out != nil {
			t.Fatal("fenced operation accepted", out, err)
		}
	})
	t.Run("corrupt_receipt_cannot_redirect_the_reader", func(t *testing.T) {
		restore := rewriteOperationProof(t, f.admins[0], workflow, ownerResult.OperationID)
		defer restore()
		out, err := f.reads.PrivacyOperation(ctx, f.fresh(), ownerResult.OperationID)
		if fault.Code(err) != "dependency_unavailable" || out != nil {
			t.Fatal("unverified source receipt granted access", out, err)
		}
	})
	t.Run("ambiguous_targets_fail_closed", func(t *testing.T) {
		restore := rewriteOperationProof(t, f.admins[0], ownerWorkflowID(t, f.admins[0], own), linked.OperationID)
		defer restore()
		out, err := f.reads.PrivacyOperation(ctx, f.fresh(), linked.OperationID)
		if fault.Code(err) != "dependency_unavailable" || out != nil {
			t.Fatal("conflicting owner routes were guessed", out, err)
		}
	})
	t.Run("fresh_actor_facts_and_cancellation_are_required", func(t *testing.T) {
		for _, mode := range []string{"stale", "blocked", "deleting"} {
			snapshot := f.fresh()
			if mode == "stale" {
				snapshot.CheckedAt = time.Now().Add(-6 * time.Second)
			} else {
				for i := range snapshot.Statuses {
					if snapshot.Statuses[i].ID == snapshot.Actor {
						if mode == "blocked" {
							snapshot.Statuses[i].Blocked = true
						} else {
							snapshot.Statuses[i].State = "DELETING"
						}
					}
				}
			}
			out, err := f.reads.PrivacyOperation(ctx, snapshot, linked.OperationID)
			if err == nil || out != nil {
				t.Fatal("actor without fresh active access accepted", mode, out, err)
			}
		}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		out, err := f.reads.PrivacyOperation(canceled, f.fresh(), linked.OperationID)
		if fault.Code(err) != "dependency_unavailable" || out != nil {
			t.Fatal("canceled read returned a result", out, err)
		}
	})
	t.Run("reads_current_target_state", func(t *testing.T) {
		// This tests reading a state change, not the journal's durability protocol.
		if _, err := f.admins[1].Exec(ctx, `UPDATE app.privacy_intents SET state='DURABLE',
            journal_reference=envelope_hash,acknowledged_at=now() WHERE id=$1`, linked.OperationID); err != nil {
			t.Fatal(err)
		}
		expectOperation(t, f.reads, f.fresh(), linked.OperationID, "DURABLE")
	})
	t.Log("Real two-primary operation reads verified author receipt, owner isolation, exact status, ledger retention, corruption/fencing and released source connections")
}

func TestPrivacyOperationWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_memories_operations")
	_, router := memoryReadRouterWithLimit(t, fixture, 1, 1)
	reads, err := postgres.NewRoutedReads(router)
	if err != nil {
		t.Fatal(err)
	}
	db, err := pgx.Connect(t.Context(), fixture.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	owner := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	var operation, state string
	if err := db.QueryRow(t.Context(), `SELECT id::text,state FROM app.privacy_intents WHERE owner_id=$1 ORDER BY created_at,id LIMIT 1`, owner).Scan(&operation, &state); err != nil {
		t.Fatal(err)
	}
	snapshot := access.Snapshot{Actor: owner, CheckedAt: time.Now(),
		Statuses: []identity.AccountStatus{{ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true}},
		Profiles: []identity.ProfileCard{{ID: owner, Handle: "read_" + owner[:8], DisplayName: "Healthy B", Avatar: "planet-sage", Version: 1}},
	}
	if state == "PENDING" {
		state = "APPLIED_PENDING_JOURNAL"
	}
	started := time.Now()
	expectOperation(t, reads, snapshot, operation, state)
	out, err := reads.PrivacyOperation(t.Context(), snapshot, uuid.NewString())
	if fault.Code(err) != "resource_not_found" || out != nil {
		t.Fatal("an unknown operation queried the unavailable foreign primary", out, err)
	}
	t.Logf("Healthy B existing and unknown operation reads completed in %s with A physically paused", time.Since(started))
}
