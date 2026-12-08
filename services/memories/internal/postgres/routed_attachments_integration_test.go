//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/testkit"
)

func routedReservation(owner, memoryID, epoch string) wire.Reservation {
	hash := sha256.Sum256([]byte("routed attachment"))
	return wire.Reservation{AssetID: uuid.NewString(), UploadID: uuid.NewString(), OwnerID: owner,
		MemoryID: memoryID, RecoveryEpoch: epoch, Kind: "IMAGE", DisplayName: "attachment.png", RequestHash: hash[:]}
}

func readyRoutedAttachment(t *testing.T, f memoryReadFixture, attachments *postgres.RoutedAttachments, owner string) wire.Result {
	t.Helper()
	ctx := t.Context()
	input := routedReservation(owner, f.records[owner][0], f.source.Epoch)
	snapshot := actorSnapshot(f, owner)
	first, err := attachments.ReserveAttachment(ctx, snapshot, input)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := attachments.ReserveAttachment(ctx, snapshot, input)
	if err != nil || replay != first || first.State != "RESERVED" {
		t.Fatal("reservation replay changed identity", replay, err)
	}
	if _, err = attachments.BindAttachment(ctx, snapshot, first.Fence); err != nil {
		t.Fatal(err)
	}
	result := readyResult(first.Fence)
	if _, err = attachments.ApplyAttachment(ctx, result, commandAuthority(f).statuses[owner]); err != nil {
		t.Fatal(err)
	}
	return result
}

func TestRoutedAttachments(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_attachments")
	prepareCommandOwners(t, f)
	// Exercise nested request/lifecycle transactions with only one connection
	// available per primary, rather than hiding retained roots behind a pool.
	_, router := memoryReadRouterWithLimit(t, f.source, 1, 1)
	attachments, err := postgres.NewRoutedAttachments(router)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	var ready wire.Result
	t.Run("owner_reservation_binding_callback_and_current_viewer_permission", func(t *testing.T) {
		ready = readyRoutedAttachment(t, f, attachments, f.b)
		variant := ready.Descriptor.Variants[0].ID
		first, err := attachments.ApplyAttachment(ctx, ready, commandAuthority(f).statuses[f.b])
		if err != nil {
			t.Fatal(err)
		}
		replay, err := attachments.ApplyAttachment(ctx, ready, commandAuthority(f).statuses[f.b])
		if err != nil || replay != first {
			t.Fatal("physical replay changed revision", replay, err)
		}
		conflict := ready
		conflict.State = "FAILED"
		if _, err = attachments.ApplyAttachment(ctx, conflict, commandAuthority(f).statuses[f.b]); fault.Code(err) != "state_conflict" {
			t.Fatal("same revision accepted a different physical result", err)
		}
		permission, err := attachments.AuthorizeMedia(ctx, f.fresh(), f.b, ready.Fence.AssetID, variant)
		if err != nil || permission.Owner || permission.Fence != ready.Fence || permission.Variant == nil || permission.ManifestID != ready.Descriptor.ManifestID {
			t.Fatal("viewer permission changed the logical owner or manifest", permission, err)
		}
		if _, err = attachments.AuthorizeMedia(ctx, f.fresh(), f.b, ready.Fence.AssetID, ""); fault.Code(err) != "resource_not_found" {
			t.Fatal("viewer obtained the original", err)
		}
		permission, err = attachments.AuthorizeMedia(ctx, actorSnapshot(f, f.b), f.b, ready.Fence.AssetID, "")
		if err != nil || !permission.Owner || permission.Variant != nil {
			t.Fatal("owner could not access its original", permission, err)
		}
		if _, err = attachments.ReserveAttachment(ctx, f.fresh(), routedReservation(f.b, ready.Fence.MemoryID, f.source.Epoch)); fault.Code(err) != "operation_not_allowed" {
			t.Fatal("viewer invented an owner reservation", err)
		}
	})
	t.Run("owner_hint_is_a_SQL_predicate_even_on_the_same_primary", func(t *testing.T) {
		own := readyRoutedAttachment(t, f, attachments, f.actor)
		if _, err := attachments.AuthorizeMedia(ctx, f.fresh(), f.a, own.Fence.AssetID, ""); fault.Code(err) != "resource_not_found" {
			t.Fatal("same-primary owner hint disclosed the actor's unselected rows", err)
		}
		// A historical misplaced copy must not replace the primary's descriptor.
		mirror, _ := json.Marshal(ready.Descriptor)
		if _, err := f.admins[0].Exec(ctx, `INSERT INTO app.attachment_slots
    (id,owner_id,memory_id,upload_session_id,state,kind,display_name,position,memory_generation,owner_generation,descriptor)
    VALUES($1,$2,$3,$4,'READY','IMAGE','Misplaced attachment',1,1,1,$5)`,
			ready.Fence.AssetID, f.b, ready.Fence.MemoryID, ready.Fence.UploadID, mirror); err != nil {
			t.Fatal(err)
		}
		permission, err := attachments.AuthorizeMedia(ctx, f.fresh(), f.b, ready.Fence.AssetID, ready.Descriptor.Variants[0].ID)
		if err != nil || permission.Filename != "attachment.png" {
			t.Fatal("routed read used a misplaced copy", permission, err)
		}
		if _, err = attachments.AuthorizeMedia(ctx, f.fresh(), f.a, ready.Fence.AssetID, ready.Descriptor.Variants[0].ID); fault.Code(err) != "resource_not_found" {
			t.Fatal("wrong owner selected a retained copy", err)
		}
	})
	t.Run("missing_facts_expired_snapshot_and_revoked_ACL_fail_closed", func(t *testing.T) {
		snapshot := f.fresh()
		snapshot.Statuses = snapshot.Statuses[:1]
		if _, err := attachments.AuthorizeMedia(ctx, snapshot, f.b, ready.Fence.AssetID, ready.Descriptor.Variants[0].ID); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("missing owner fact accepted", err)
		}
		snapshot = f.fresh()
		snapshot.CheckedAt = time.Now().Add(-6 * time.Second)
		if _, err := attachments.AuthorizeMedia(ctx, snapshot, f.b, ready.Fence.AssetID, ""); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("stale snapshot accepted", err)
		}
		if _, err := f.admins[1].Exec(ctx, `DELETE FROM app.category_group_grants WHERE owner_id=$1`, f.b); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, err := f.admins[1].Exec(context.Background(), `INSERT INTO app.category_group_grants(owner_id,category_id,group_id)
    SELECT owner_id,$2,id FROM app.audience_groups WHERE owner_id=$1`, f.b, f.categories[f.b])
			if err != nil {
				t.Error(err)
			}
		})
		if _, err := attachments.AuthorizeMedia(ctx, f.fresh(), f.b, ready.Fence.AssetID, ready.Descriptor.Variants[0].ID); fault.Code(err) != "resource_not_found" {
			t.Fatal("issued physical descriptor bypassed current ACL", err)
		}
	})
	t.Run("callback_rolls_back_with_audit_and_retries_the_exact_result", func(t *testing.T) {
		update := ready
		update.Revision++
		var before, version int64
		if err := f.admins[1].QueryRow(ctx, `SELECT physical_revision,version FROM app.attachment_slots WHERE id=$1`, ready.Fence.AssetID).Scan(&before, &version); err != nil {
			t.Fatal(err)
		}
		if _, err := f.admins[1].Exec(ctx, `CREATE FUNCTION app.fixture_attachment_audit() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN
    RAISE EXCEPTION 'fixture audit unavailable' USING ERRCODE='40001';END;$$;
    CREATE TRIGGER fixture_attachment_audit BEFORE INSERT ON app.audit_events FOR EACH ROW EXECUTE FUNCTION app.fixture_attachment_audit()`); err != nil {
			t.Fatal(err)
		}
		remove := func() {
			_, err := f.admins[1].Exec(context.Background(), `DROP TRIGGER IF EXISTS fixture_attachment_audit ON app.audit_events;DROP FUNCTION IF EXISTS app.fixture_attachment_audit()`)
			if err != nil {
				t.Error(err)
			}
		}
		t.Cleanup(remove)
		receipt, err := attachments.ApplyAttachment(ctx, update, commandAuthority(f).statuses[f.b])
		if fault.Code(err) != "dependency_unavailable" || receipt.Fence.AssetID != "" {
			t.Fatal("failed commit exposed a successful callback receipt", receipt, err)
		}
		var after, afterVersion int64
		if err = f.admins[1].QueryRow(ctx, `SELECT physical_revision,version FROM app.attachment_slots WHERE id=$1`, ready.Fence.AssetID).Scan(&after, &afterVersion); err != nil || after != before || afterVersion != version {
			t.Fatal("physical state survived the failed audit", after, afterVersion, err)
		}
		remove()
		first, err := attachments.ApplyAttachment(ctx, update, commandAuthority(f).statuses[f.b])
		if err != nil || first.Revision != update.Revision || first.Version != version+1 {
			t.Fatal("repaired callback did not resume", first, err)
		}
		replay, err := attachments.ApplyAttachment(ctx, update, commandAuthority(f).statuses[f.b])
		if err != nil || replay != first {
			t.Fatal("lost acknowledgement repeated the physical effect", replay, err)
		}
		ready = update
	})
	t.Run("request_deadline_covers_nested_binding_and_rolls_back", func(t *testing.T) {
		input := routedReservation(f.b, ready.Fence.MemoryID, f.source.Epoch)
		receipt, err := attachments.ReserveAttachment(ctx, actorSnapshot(f, f.b), input)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.admins[1].Exec(ctx, `CREATE FUNCTION app.fixture_attachment_delay() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN
    PERFORM pg_sleep(3);RETURN NEW;END;$$;
    CREATE TRIGGER fixture_attachment_delay BEFORE INSERT ON app.audit_events FOR EACH ROW EXECUTE FUNCTION app.fixture_attachment_delay()`); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if _, err := f.admins[1].Exec(context.Background(), `DROP TRIGGER fixture_attachment_delay ON app.audit_events;DROP FUNCTION app.fixture_attachment_delay()`); err != nil {
				t.Error(err)
			}
		})
		started := time.Now()
		failed, err := attachments.BindAttachment(ctx, actorSnapshot(f, f.b), receipt.Fence)
		if fault.Code(err) != "dependency_unavailable" || failed.Fence.AssetID != "" || time.Since(started) > 2800*time.Millisecond {
			t.Fatal("binding escaped its bounded request deadline", failed, time.Since(started), err)
		}
		var state string
		if err = f.admins[1].QueryRow(ctx, `SELECT state FROM app.attachment_slots WHERE id=$1`, input.AssetID).Scan(&state); err != nil || state != "RESERVED" {
			t.Fatal("deadline left a partially bound slot", state, err)
		}
	})
	t.Run("generation_status_and_primary_fences_cannot_activate_old_results", func(t *testing.T) {
		status := commandAuthority(f).statuses[f.b]
		badStatus := status
		badStatus.Version = 0
		if _, err := attachments.ApplyAttachment(ctx, ready, badStatus); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("malformed authority fact accepted", err)
		}
		old := ready
		old.Fence.MemoryGeneration++
		if receipt, err := attachments.ApplyAttachment(ctx, old, status); err != nil || !receipt.Terminal {
			t.Fatal("wrong lifecycle did not terminate", receipt, err)
		}
		status.Provisioned = false
		if receipt, err := attachments.ApplyAttachment(ctx, ready, status); err != nil || !receipt.Terminal {
			t.Fatal("unprovisioned owner accepted a callback", receipt, err)
		}
		route, _ := f.catalog.Owner(f.b)
		if _, err := f.admins[1].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if _, err := f.admins[1].Exec(context.Background(), `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, route.Bucket); err != nil {
				t.Error(err)
			}
		})
		if permission, err := attachments.AuthorizeMedia(ctx, f.fresh(), f.b, ready.Fence.AssetID, ready.Descriptor.Variants[0].ID); fault.Code(err) != "dependency_unavailable" || permission.Fence.AssetID != "" {
			t.Fatal("fenced owner exposed media permission", permission, err)
		}
		if receipt, err := attachments.ApplyAttachment(ctx, ready, commandAuthority(f).statuses[f.b]); fault.Code(err) != "dependency_unavailable" || receipt.Fence.AssetID != "" {
			t.Fatal("fenced owner acknowledged a callback", receipt, err)
		}
	})
}

func TestAttachmentsWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_memories_attachments")
	_, router := memoryReadRouterWithLimit(t, fixture, 1, 1)
	reads, err := postgres.NewRoutedAttachments(router)
	if err != nil {
		t.Fatal(err)
	}
	db, err := pgx.Connect(t.Context(), fixture.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	owner := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	var memoryID string
	if err = db.QueryRow(t.Context(), `SELECT id::text FROM app.memories WHERE owner_id=$1 AND state='PUBLISHED' ORDER BY id LIMIT 1`, owner).Scan(&memoryID); err != nil {
		t.Fatal(err)
	}
	status := identity.AccountStatus{ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true}
	snapshot := access.Snapshot{Actor: owner, CheckedAt: time.Now(), Statuses: []identity.AccountStatus{status}}
	started := time.Now()
	input := routedReservation(owner, memoryID, fixture.Epoch)
	receipt, err := reads.ReserveAttachment(t.Context(), snapshot, input)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = reads.BindAttachment(t.Context(), snapshot, receipt.Fence); err != nil {
		t.Fatal(err)
	}
	ready := readyResult(receipt.Fence)
	if _, err = reads.ApplyAttachment(t.Context(), ready, status); err != nil {
		t.Fatal(err)
	}
	permission, err := reads.AuthorizeMedia(t.Context(), snapshot, owner, input.AssetID, ready.Descriptor.Variants[0].ID)
	if err != nil || !permission.Owner || permission.Fence.AssetID != input.AssetID {
		t.Fatal("healthy owner depended on the paused primary", permission, err)
	}
	t.Logf("Healthy B reserved, bound, applied and authorized an attachment with A physically paused in %s", time.Since(started))
}
