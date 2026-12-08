//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/testkit"
)

func readyMaterial(t *testing.T, f memoryReadFixture, attachments *postgres.RoutedAttachments, owner, memoryID string) wire.Result {
	t.Helper()
	return materialWithState(t, f, attachments, owner, memoryID, false)
}

func materialWithState(t *testing.T, f memoryReadFixture, attachments *postgres.RoutedAttachments, owner, memoryID string, failed bool) wire.Result {
	t.Helper()
	snapshot := actorSnapshot(f, owner)
	receipt, err := attachments.ReserveAttachment(t.Context(), snapshot, routedReservation(owner, memoryID, f.source.Epoch))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = attachments.BindAttachment(t.Context(), snapshot, receipt.Fence); err != nil {
		t.Fatal(err)
	}
	result := readyResult(receipt.Fence)
	if failed {
		result.State, result.FailureCode = "FAILED", "codec_failed"
		result.Descriptor.Variants = nil
	}
	if _, err = attachments.ApplyAttachment(t.Context(), result, commandAuthority(f).statuses[owner]); err != nil {
		t.Fatal(err)
	}
	return result
}

func materialVersion(t *testing.T, db *pgx.Conn, asset string) int64 {
	t.Helper()
	var version int64
	if err := db.QueryRow(t.Context(), `SELECT version FROM app.attachment_slots WHERE id=$1`, asset).Scan(&version); err != nil {
		t.Fatal(err)
	}
	return version
}

func memoryVersion(t *testing.T, db *pgx.Conn, id string) int64 {
	t.Helper()
	var version int64
	if err := db.QueryRow(t.Context(), `SELECT version FROM app.memories WHERE id=$1`, id).Scan(&version); err != nil {
		t.Fatal(err)
	}
	return version
}

func TestRoutedMaterialCommands(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_materials")
	prepareCommandOwners(t, f)
	_, router := memoryReadRouterWithLimit(t, f.source, 1, 1)
	directory := &socialDirectory{inner: commandAuthority(f), admins: f.admins}
	source := access.Service{Directory: directory, Relations: noCommandRelations{}}
	commands, err := postgres.NewRoutedCommands(router, source, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	attachments, err := postgres.NewRoutedAttachments(router)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	album := uuid.NewString()
	db := f.admins[1]
	if _, err = db.Exec(ctx, `INSERT INTO app.collections(id,owner_id,title,share_with_friends,collaborative)
        VALUES($1,$2,'Materials',false,false)`, album, f.b); err != nil {
		t.Fatal(err)
	}
	grant := func(enable bool) {
		t.Helper()
		statement := `DELETE FROM app.collection_members WHERE collection_id=$1 AND user_id=$2`
		if enable {
			statement = `INSERT INTO app.collection_members(collection_id,user_id,role) VALUES($1,$2,'editor') ON CONFLICT DO NOTHING`
		}
		if _, err := db.Exec(ctx, statement, album, f.actor); err != nil {
			t.Fatal(err)
		}
	}
	grant(true)
	for _, id := range f.records[f.b][:2] {
		if _, err = db.Exec(ctx, `INSERT INTO app.collection_memories(collection_id,memory_id,owner_id,position)
            VALUES($1,$2,$3,1)`, album, id, f.b); err != nil {
			t.Fatal(err)
		}
	}
	ready := func(t *testing.T, index int) wire.Result {
		return readyMaterial(t, f, attachments, f.b, f.records[f.b][index])
	}

	t.Run("coeditor_updates_on_storage_primary_with_actor_audit_and_bound_replay", func(t *testing.T) {
		asset := ready(t, 0).Fence.AssetID
		version := materialVersion(t, db, asset)
		caption, name := "Coeditor caption", "A shared moment"
		c := ownerMutation(f.actor, "PATCH /api/v1/media/"+asset)
		out, err := commands.UpdateMedia(ctx, f.fresh(), f.b, c, asset, version, &caption, &name)
		if err != nil || out.ID != asset || out.Status != 200 || out.Replayed {
			t.Fatal(out, err)
		}
		replay, err := commands.UpdateMedia(ctx, f.fresh(), f.b, c, asset, version, &caption, &name)
		if err != nil || !replay.Replayed || replay.ID != asset || materialVersion(t, db, asset) != version+1 {
			t.Fatal("update replay repeated an effect", replay, err)
		}
		changed := "Different request under the same caller hash"
		if _, err = commands.UpdateMedia(ctx, f.fresh(), f.b, c, asset, version, &changed, &name); fault.Code(err) != "idempotency_conflict" {
			t.Fatal("payload not bound", err)
		}
		if _, err = commands.UpdateMedia(ctx, f.fresh(), f.a, c, asset, version, &caption, &name); fault.Code(err) != "idempotency_conflict" {
			t.Fatal("target not bound", err)
		}
		var owner, actor, saved string
		var count int
		if err = db.QueryRow(ctx, `SELECT owner_id::text,actor_id::text FROM app.audit_events WHERE entity_id=$1 AND action='media.updated'`, asset).Scan(&owner, &actor); err != nil || owner != f.b || actor != f.actor {
			t.Fatal("wrong audit attribution", owner, actor, err)
		}
		if err = db.QueryRow(ctx, `SELECT caption FROM app.attachment_slots WHERE id=$1`, asset).Scan(&saved); err != nil || saved != caption {
			t.Fatal(saved, err)
		}
		if err = f.admins[0].QueryRow(ctx, `SELECT count(*) FROM app.attachment_slots WHERE id=$1`, asset).Scan(&count); err != nil || count != 0 {
			t.Fatal("effect reached the actor primary", count, err)
		}
	})

	t.Run("failed_target_commit_restarts_from_captured_input", func(t *testing.T) {
		asset := ready(t, 1).Fence.AssetID
		version := materialVersion(t, db, asset)
		caption := "Accepted before failure"
		c := ownerMutation(f.actor, "PATCH /api/v1/media/"+asset)
		rejectOwnerReceipt(t, db, true)
		_, err := commands.UpdateMedia(ctx, f.fresh(), f.b, c, asset, version, &caption, nil)
		rejectOwnerReceipt(t, db, false)
		if fault.Code(err) != "dependency_unavailable" || materialVersion(t, db, asset) != version {
			t.Fatal("failed target commit leaked an effect", err)
		}
		workflow := ownerWorkflowID(t, f.admins[0], c)
		caption = "Changed after admission"
		restarted, err := postgres.NewRoutedCommands(router, source, memoryReadKeys())
		if err == nil {
			err = restarted.Execute(ctx, f.actor, workflow)
		}
		if err != nil {
			t.Fatal(err)
		}
		var saved string
		if err = db.QueryRow(ctx, `SELECT caption FROM app.attachment_slots WHERE id=$1`, asset).Scan(&saved); err != nil || saved != "Accepted before failure" {
			t.Fatal("recovery read a caller pointer", saved, err)
		}
		original := "Accepted before failure"
		replay, err := restarted.UpdateMedia(ctx, f.fresh(), f.b, c, asset, version, &original, nil)
		if err != nil || !replay.Replayed || materialVersion(t, db, asset) != version+1 {
			t.Fatal(replay, err)
		}
	})

	t.Run("lost_actor_ack_uses_target_receipt_after_revocation", func(t *testing.T) {
		asset := ready(t, 1).Fence.AssetID
		version := materialVersion(t, db, asset)
		name := "Durable committed name"
		c := ownerMutation(f.actor, "PATCH /api/v1/media/"+asset)
		rejectOwnerAck(t, f.admins[0], true)
		_, err := commands.UpdateMedia(ctx, f.fresh(), f.b, c, asset, version, nil, &name)
		rejectOwnerAck(t, f.admins[0], false)
		if fault.Code(err) != "dependency_unavailable" || materialVersion(t, db, asset) != version+1 {
			t.Fatal("ack failure lost target effect", err)
		}
		workflow := ownerWorkflowID(t, f.admins[0], c)
		grant(false)
		defer grant(true)
		directory.fail = f.actor
		err = commands.Execute(ctx, f.actor, workflow)
		directory.fail = ""
		if err != nil {
			t.Fatal("immutable receipt required another permission RPC", err)
		}
		replay, err := commands.UpdateMedia(ctx, f.fresh(), f.b, c, asset, version, nil, &name)
		if err != nil || !replay.Replayed {
			t.Fatal("accepted result lost after permission revocation", replay, err)
		}
		next := ownerMutation(f.actor, "PATCH /api/v1/media/"+asset)
		if _, err = commands.UpdateMedia(ctx, f.fresh(), f.b, next, asset, version+1, nil, &name); fault.Code(err) != "resource_not_found" {
			t.Fatal("revoked coeditor wrote a new command", err)
		}
		grant(true)
	})

	t.Run("reprocess_and_retry_advance_generation_once_and_fence_old_callbacks", func(t *testing.T) {
		for _, failed := range []bool{false, true} {
			result := materialWithState(t, f, attachments, f.b, f.records[f.b][2], failed)
			asset := result.Fence.AssetID
			version := materialVersion(t, db, asset)
			path := "POST /api/v1/media/" + asset + "/reprocess"
			if failed {
				path = "POST /api/v1/media/" + asset + "/retry"
			}
			c := ownerMutation(f.b, path)
			invoke := func() (memory.Mutation, error) {
				if failed {
					return commands.RetryMedia(ctx, actorSnapshot(f, f.b), f.b, c, asset, version)
				}
				return commands.ReprocessMedia(ctx, actorSnapshot(f, f.b), f.b, c, asset, version)
			}
			out, err := invoke()
			if err != nil || out.Status != 202 || out.Pending {
				t.Fatal(out, err)
			}
			replay, err := invoke()
			if err != nil || !replay.Replayed {
				t.Fatal(replay, err)
			}
			var generation int64
			var actions, jobs int
			if err = db.QueryRow(ctx, `SELECT generation,(SELECT count(*) FROM app.attachment_actions WHERE asset_id=$1 AND kind='REPROCESS'),
                (SELECT count(*) FROM app.jobs j JOIN app.attachment_actions a ON a.id=j.aggregate_id WHERE a.asset_id=$1 AND j.kind='ATTACHMENT_ACTION')
                FROM app.attachment_slots WHERE id=$1`, asset).Scan(&generation, &actions, &jobs); err != nil || generation != result.Fence.AssetGeneration+1 || actions != 1 || jobs != 1 || materialVersion(t, db, asset) != version+1 {
				t.Fatal("replayed restart duplicated generation or job", generation, actions, jobs, err)
			}
			result.Revision++
			receipt, err := attachments.ApplyAttachment(ctx, result, commandAuthority(f).statuses[f.b])
			if err != nil || !receipt.Terminal {
				t.Fatal("old generation callback remained live", receipt, err)
			}
		}
	})

	t.Run("delete_commits_one_privacy_intent_action_and_attributed_audit", func(t *testing.T) {
		result := ready(t, 0)
		asset := result.Fence.AssetID
		version := materialVersion(t, db, asset)
		c := ownerMutation(f.actor, "DELETE /api/v1/media/"+asset)
		out, err := commands.DeleteMedia(ctx, f.fresh(), f.b, c, asset, version)
		if err != nil || out.Status != 202 || out.OperationID == "" {
			t.Fatal(out, err)
		}
		replay, err := commands.DeleteMedia(ctx, f.fresh(), f.b, c, asset, version)
		if err != nil || !replay.Replayed || replay.OperationID != out.OperationID || materialVersion(t, db, asset) != version+1 {
			t.Fatal(replay, err)
		}
		var state, actor string
		var terminal bool
		var intents, actions, jobs int
		if err = db.QueryRow(ctx, `SELECT state,terminal,(SELECT count(*) FROM app.privacy_intents WHERE id=$2),
            (SELECT count(*) FROM app.attachment_actions WHERE asset_id=$1 AND privacy_intent_id=$2 AND kind='DETACH'),
            (SELECT count(*) FROM app.jobs j JOIN app.attachment_actions a ON a.id=j.aggregate_id WHERE a.asset_id=$1 AND j.kind='ATTACHMENT_ACTION')
            FROM app.attachment_slots WHERE id=$1`, asset, out.OperationID).Scan(&state, &terminal, &intents, &actions, &jobs); err != nil || state != "PURGING" || !terminal || intents != 1 || actions != 1 || jobs != 1 {
			t.Fatal(state, terminal, intents, actions, jobs, err)
		}
		if err = db.QueryRow(ctx, `SELECT actor_id::text FROM app.audit_events WHERE entity_id=$1 AND action='media.purge_requested'`, asset).Scan(&actor); err != nil || actor != f.actor {
			t.Fatal(actor, err)
		}
		if _, err = attachments.AuthorizeMedia(ctx, f.fresh(), f.b, asset, result.Descriptor.Variants[0].ID); fault.Code(err) != "resource_not_found" {
			t.Fatal("purged material still readable", err)
		}
	})

	t.Run("last_published_content_refusal_has_a_stable_negative_receipt", func(t *testing.T) {
		result := ready(t, 3)
		id, asset := result.Fence.MemoryID, result.Fence.AssetID
		if _, err := db.Exec(ctx, `UPDATE app.memories SET title='',body_markdown='' WHERE id=$1`, id); err != nil {
			t.Fatal(err)
		}
		version := materialVersion(t, db, asset)
		c := ownerMutation(f.b, "DELETE /api/v1/media/"+asset)
		_, err := commands.DeleteMedia(ctx, actorSnapshot(f, f.b), f.b, c, asset, version)
		if fault.Code(err) != "empty_published_memory" || materialVersion(t, db, asset) != version {
			t.Fatal("last published content removed", err)
		}
		reprocess := ownerMutation(f.b, "POST /api/v1/media/"+asset+"/reprocess")
		if _, err = commands.ReprocessMedia(ctx, actorSnapshot(f, f.b), f.b, reprocess, asset, version); fault.Code(err) != "empty_published_memory" {
			t.Fatal(err)
		}
		if _, err = db.Exec(ctx, `UPDATE app.memories SET title='Restored text' WHERE id=$1`, id); err != nil {
			t.Fatal(err)
		}
		if _, err = commands.DeleteMedia(ctx, actorSnapshot(f, f.b), f.b, c, asset, version); fault.Code(err) != "empty_published_memory" {
			t.Fatal("negative receipt was reevaluated", err)
		}
		next := ownerMutation(f.b, c.Scope)
		if _, err = commands.DeleteMedia(ctx, actorSnapshot(f, f.b), f.b, next, asset, version); err != nil {
			t.Fatal("new request could not remove non-last content", err)
		}
	})

	t.Run("original_inspection_and_economy_remain_owner_only", func(t *testing.T) {
		result := ready(t, 0)
		asset := result.Fence.AssetID
		version := materialVersion(t, db, asset)
		if _, err := attachments.InspectAttachment(ctx, f.fresh(), f.b, asset); fault.Code(err) != "resource_not_found" {
			t.Fatal("coeditor obtained original metadata", err)
		}
		own, err := attachments.InspectAttachment(ctx, actorSnapshot(f, f.b), f.b, asset)
		if err != nil || own.Fence != result.Fence || own.State != "READY" || own.Version != version {
			t.Fatal(own, err)
		}
		c := ownerMutation(f.actor, "POST /api/v1/media/"+asset+"/economy")
		if _, err = commands.AdmitEconomyCommand(ctx, f.fresh(), f.b, c, asset, version, result.Descriptor.Variants[0].ID, false); fault.Code(err) != "operation_not_allowed" {
			t.Fatal("coeditor retired the owner's original", err)
		}
		ownerCommand := ownerMutation(f.b, c.Scope)
		out, err := commands.AdmitEconomyCommand(ctx, actorSnapshot(f, f.b), f.b, ownerCommand, asset, version, result.Descriptor.Variants[0].ID, false)
		if err != nil || out.Status != 202 || !out.Pending || out.ID == asset {
			t.Fatal(out, err)
		}
		replay, err := commands.AdmitEconomyCommand(ctx, actorSnapshot(f, f.b), f.b, ownerCommand, asset, version, result.Descriptor.Variants[0].ID, false)
		if err != nil || !replay.Replayed || replay.ID != out.ID || !replay.Pending {
			t.Fatal(replay, err)
		}
		var admissions, jobs int
		if err = db.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.economy_commands WHERE asset_id=$1),
            (SELECT count(*) FROM app.jobs WHERE kind='ECONOMY_COMMAND' AND aggregate_id=$2)`, asset, out.ID).Scan(&admissions, &jobs); err != nil || admissions != 1 || jobs != 1 {
			t.Fatal(admissions, jobs, err)
		}
		caption := "Blocked while original retirement is pending"
		if _, err = commands.UpdateMedia(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "PATCH /api/v1/media/"+asset), asset, version, &caption, nil); fault.Code(err) != "dependency_unavailable" || materialVersion(t, db, asset) != version {
			t.Fatal("economy reservation did not guard If-Match", err)
		}
	})

	t.Run("metadata_rechecks_current_source_generation_and_limits_fields", func(t *testing.T) {
		result := ready(t, 4)
		id, asset := result.Fence.MemoryID, result.Fence.AssetID
		snapshot := actorSnapshot(f, f.b)
		inspected, err := attachments.InspectAttachment(ctx, snapshot, f.b, asset)
		if err != nil {
			t.Fatal(err)
		}
		version := memoryVersion(t, db, id)
		patch := memory.Patch{Location: memory.Optional[memory.Location]{Set: true, Value: &memory.Location{Lon: 69.29, Lat: 41.35, Source: "EXIF_ACCEPTED"}}}
		c := ownerMutation(f.b, "POST /api/v1/memories/"+id+"/apply-metadata")
		out, err := commands.ApplyMediaMetadata(ctx, snapshot, f.b, c, id, version, inspected, patch)
		if err != nil || out.ID != id || out.Status != 202 || out.OperationID == "" {
			t.Fatal(out, err)
		}
		replay, err := commands.ApplyMediaMetadata(ctx, actorSnapshot(f, f.b), f.b, c, id, version, inspected, patch)
		if err != nil || !replay.Replayed || memoryVersion(t, db, id) != version+1 {
			t.Fatal(replay, err)
		}
		if _, err = commands.ReprocessMedia(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "POST /api/v1/media/"+asset+"/reprocess"), asset, inspected.Version); err != nil {
			t.Fatal(err)
		}
		next := ownerMutation(f.b, c.Scope)
		if _, err = commands.ApplyMediaMetadata(ctx, actorSnapshot(f, f.b), f.b, next, id, version+1, inspected, patch); fault.Code(err) != "state_conflict" {
			t.Fatal("stale physical metadata applied to a new generation", err)
		}
		// An identical captured command still replays its immutable result.
		if out, err = commands.ApplyMediaMetadata(ctx, actorSnapshot(f, f.b), f.b, c, id, version, inspected, patch); err != nil || !out.Replayed {
			t.Fatal(out, err)
		}
		var lon, lat float64
		if err = db.QueryRow(ctx, `SELECT ST_X(approved_location),ST_Y(approved_location) FROM app.memories WHERE id=$1`, id).Scan(&lon, &lat); err != nil || lon != 69.29 || lat != 41.35 {
			t.Fatal(lon, lat, err)
		}
	})

	t.Run("same_primary_wrong_owner_and_legacy_foreign_album_are_rejected", func(t *testing.T) {
		own := readyMaterial(t, f, attachments, f.actor, f.records[f.actor][0])
		caption := "Forbidden"
		version := materialVersion(t, f.admins[0], own.Fence.AssetID)
		if _, err := commands.UpdateMedia(ctx, f.fresh(), f.a, ownerMutation(f.actor, "PATCH /api/v1/media/"+own.Fence.AssetID), own.Fence.AssetID, version, &caption, nil); fault.Code(err) != "resource_not_found" || materialVersion(t, f.admins[0], own.Fence.AssetID) != version {
			t.Fatal("same-primary owner substitution accepted", err)
		}
		result := ready(t, 5)
		asset, id := result.Fence.AssetID, result.Fence.MemoryID
		foreign := uuid.NewString()
		if _, err := db.Exec(ctx, `INSERT INTO app.collections(id,owner_id,title) VALUES($1,$2,'Historical foreign album')`, foreign, f.a); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `INSERT INTO app.collection_memories(collection_id,memory_id,owner_id,position) VALUES($1,$2,$3,1)`, foreign, id, f.b); err != nil {
			t.Fatal(err)
		}
		version = materialVersion(t, db, asset)
		c := ownerMutation(f.b, "PATCH /api/v1/media/"+asset)
		if _, err := commands.UpdateMedia(ctx, actorSnapshot(f, f.b), f.b, c, asset, version, &caption, nil); fault.Code(err) != "dependency_unavailable" || materialVersion(t, db, asset) != version {
			t.Fatal("legacy edge became a local grant", err)
		}
		if _, err := db.Exec(ctx, `DELETE FROM app.collection_memories WHERE collection_id=$1`, foreign); err != nil {
			t.Fatal(err)
		}
		if _, err := commands.UpdateMedia(ctx, actorSnapshot(f, f.b), f.b, c, asset, version, &caption, nil); err != nil {
			t.Fatal("recoverable graph refusal became permanent", err)
		}
	})

	t.Run("clearing_caption_preserves_omitted_name", func(t *testing.T) {
		result := ready(t, 7)
		asset := result.Fence.AssetID
		version := materialVersion(t, db, asset)
		caption, name := "Saved caption", "Saved filename"
		if _, err := commands.UpdateMedia(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "PATCH /api/v1/media/"+asset), asset, version, &caption, &name); err != nil {
			t.Fatal(err)
		}
		caption = ""
		if _, err := commands.UpdateMedia(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "PATCH /api/v1/media/"+asset), asset, version+1, &caption, nil); err != nil {
			t.Fatal(err)
		}
		var savedCaption, savedName string
		if err := db.QueryRow(ctx, `SELECT caption,display_name FROM app.attachment_slots WHERE id=$1`, asset).Scan(&savedCaption, &savedName); err != nil || savedCaption != "" || savedName != name {
			t.Fatal("clearing was confused with omission", savedCaption, savedName, err)
		}
	})

	t.Run("cancel_economy_has_its_own_stable_admission", func(t *testing.T) {
		result := ready(t, 8)
		asset := result.Fence.AssetID
		version := materialVersion(t, db, asset)
		c := ownerMutation(f.b, "DELETE /api/v1/media/"+asset+"/economy")
		first, err := commands.AdmitEconomyCommand(ctx, actorSnapshot(f, f.b), f.b, c, asset, version, "", true)
		if err != nil || first.Status != 202 || !first.Pending {
			t.Fatal(first, err)
		}
		replay, err := commands.AdmitEconomyCommand(ctx, actorSnapshot(f, f.b), f.b, c, asset, version, "", true)
		if err != nil || !replay.Replayed || replay.ID != first.ID {
			t.Fatal(replay, err)
		}
		var cancel bool
		var variant string
		if err = db.QueryRow(ctx, `SELECT (admission->>'cancel')::boolean,admission->>'variant_id' FROM app.economy_commands WHERE id=$1`, first.ID).Scan(&cancel, &variant); err != nil || !cancel || variant != "" {
			t.Fatal("cancel was turned into original retirement", cancel, variant, err)
		}
	})

	t.Run("cancelled_or_fenced_requests_return_no_effect_or_inspection", func(t *testing.T) {
		result := ready(t, 9)
		asset := result.Fence.AssetID
		version := materialVersion(t, db, asset)
		caption := "Must not escape a failed root"
		cancelled, stop := context.WithCancel(ctx)
		stop()
		if out, err := commands.UpdateMedia(cancelled, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "PATCH /api/v1/media/"+asset), asset, version, &caption, nil); fault.Code(err) != "dependency_unavailable" || out.ID != "" {
			t.Fatal("cancelled mutation returned an effect", out, err)
		}
		if out, err := attachments.InspectAttachment(cancelled, actorSnapshot(f, f.b), f.b, asset); fault.Code(err) != "dependency_unavailable" || out.Fence.AssetID != "" {
			t.Fatal("cancelled inspection returned private data", out, err)
		}
		route, _ := f.catalog.Owner(f.b)
		if _, err := db.Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		if out, err := commands.UpdateMedia(ctx, actorSnapshot(f, f.b), f.b, ownerMutation(f.b, "PATCH /api/v1/media/"+asset), asset, version, &caption, nil); fault.Code(err) != "dependency_unavailable" || out.ID != "" {
			t.Fatal("fenced primary returned an effect", out, err)
		}
		if out, err := attachments.InspectAttachment(ctx, actorSnapshot(f, f.b), f.b, asset); fault.Code(err) != "dependency_unavailable" || out.Fence.AssetID != "" {
			t.Fatal("fenced primary returned private data", out, err)
		}
		if _, err := db.Exec(ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, route.Bucket); err != nil {
			t.Fatal(err)
		}
		if materialVersion(t, db, asset) != version {
			t.Fatal("rejected root changed the asset version")
		}
	})

	result := ready(t, 6)
	raw, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(ctx, `CREATE TABLE app.material_fixture(result jsonb NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(ctx, `INSERT INTO app.material_fixture VALUES($1)`, raw); err != nil {
		t.Fatal(err)
	}
}

func TestMaterialCommandsWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_memories_materials")
	_, router := memoryReadRouterWithLimit(t, fixture, 1, 1)
	db, err := pgx.Connect(t.Context(), fixture.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	owner := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	status := identity.AccountStatus{ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true,
		Handle: "healthy_material", DisplayName: "Healthy owner", Avatar: "planet-sage"}
	directory := &socialDirectory{inner: &commandDirectory{statuses: map[string]identity.AccountStatus{owner: status}}, admins: []*pgx.Conn{db}}
	commands, err := postgres.NewRoutedCommands(router, access.Service{Directory: directory, Relations: noCommandRelations{}}, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	attachments, err := postgres.NewRoutedAttachments(router)
	if err != nil {
		t.Fatal(err)
	}
	var raw []byte
	if err = db.QueryRow(t.Context(), `SELECT result FROM app.material_fixture`).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var result wire.Result
	if err = json.Unmarshal(raw, &result); err != nil {
		t.Fatal(err)
	}
	snapshot := access.Snapshot{Actor: owner, CheckedAt: time.Now(), Statuses: []identity.AccountStatus{status}}
	started := time.Now()
	asset, id := result.Fence.AssetID, result.Fence.MemoryID
	caption := "Healthy primary update"
	if _, err = commands.UpdateMedia(t.Context(), snapshot, owner, ownerMutation(owner, "PATCH /api/v1/media/"+asset), asset, materialVersion(t, db, asset), &caption, nil); err != nil {
		t.Fatal(err)
	}
	inspected, err := attachments.InspectAttachment(t.Context(), snapshot, owner, asset)
	if err != nil {
		t.Fatal(err)
	}
	patch := memory.Patch{Location: memory.Optional[memory.Location]{Set: true, Value: &memory.Location{Lon: 69.3, Lat: 41.3, Source: "EXIF_ACCEPTED"}}}
	if _, err = commands.ApplyMediaMetadata(t.Context(), snapshot, owner, ownerMutation(owner, "POST /api/v1/memories/"+id+"/apply-metadata"), id, memoryVersion(t, db, id), inspected, patch); err != nil {
		t.Fatal(err)
	}
	if _, err = commands.ReprocessMedia(t.Context(), snapshot, owner, ownerMutation(owner, "POST /api/v1/media/"+asset+"/reprocess"), asset, inspected.Version); err != nil {
		t.Fatal(err)
	}
	t.Logf("Healthy B updated, inspected, applied metadata and reprocessed an attachment with A paused in %s", time.Since(started))
}
