//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	attachments "memoryplanet/contracts/attachments"
	audit "memoryplanet/contracts/audit"
	privacy "memoryplanet/contracts/privacy"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func TestRoutedMediaLifecycle(t *testing.T) {
	ctx := t.Context()
	fixture := testkit.SQLShards(t, "mp_media_jobs")
	catalog, router := mediaRouter(t, fixture)
	repository, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	queue, err := postgres.NewRoutedJobs(router)
	if err != nil {
		t.Fatal(err)
	}
	admins := []*pgx.Conn{}
	for _, node := range fixture.Nodes {
		if err := migrations.Apply(ctx, node.MigrationDSN); err != nil {
			t.Fatal(err)
		}
		if err := shards.Initialize(ctx, node.MigrationDSN, catalog, node.ID); err != nil {
			t.Fatal(err)
		}
		db, err := pgx.Connect(ctx, node.AdminDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close(context.Background()) })
		admins = append(admins, db)
	}
	owner := mediaOwner(t, catalog, "shard-b")
	coLocated, remote := mediaOwner(t, catalog, "shard-b"), mediaOwner(t, catalog, "shard-a")
	status := mediaStatus(owner)
	for _, id := range []string{owner, coLocated, remote} {
		if err := repository.Provision(ctx, provisionMediaFixture(mediaStatus(id), fixture.Epoch), mediaStatus(id)); err != nil {
			t.Fatal(err)
		}
	}
	prepare := func() uploads.Preparation {
		t.Helper()
		input := preparation(&postgres.Store{Epoch: fixture.Epoch}, status, 128)
		if _, err := repository.PrepareUpload(ctx, input, status); err != nil {
			t.Fatal(err)
		}
		return input
	}
	claim := func(kind string) jobs.Job {
		t.Helper()
		job, err := queue.Claim(ctx, []string{kind}, "media-lifecycle")
		if err != nil || job == nil {
			t.Fatal("missing lifecycle job", kind, job, err)
		}
		return *job
	}
	first := prepare()
	var cancellation attachments.Action
	t.Run("cancellation_is_durable_owner_bound_and_replayable_after_close", func(t *testing.T) {
		proof := uploads.Access{Fence: first.Fence, Mutable: true}
		var err error
		cancellation, err = repository.BeginCancellation(ctx, status, proof, "cancel-first")
		if err != nil {
			t.Fatal(err)
		}
		proof.Mutable = false
		repeated, err := repository.BeginCancellation(ctx, status, proof, "cancel-again")
		if err != nil || repeated != cancellation {
			t.Fatal("cancellation changed after logical close", repeated, err)
		}
		for _, foreign := range []string{coLocated, remote} {
			if got, err := repository.Cancellation(ctx, foreign, cancellation.ID); fault.Code(err) != "resource_not_found" || got.ID != "" {
				t.Fatal("foreign cancellation disclosed", got, err)
			}
		}
		for range 2 {
			if got, err := repository.ApplyAction(ctx, cancellation); err != nil || got.ID != cancellation.ID || got.State != "ACCEPTED" {
				t.Fatal(got, err)
			}
		}
		if job := claim("UPLOAD_CANCEL"); job.AggregateID != cancellation.ID {
			t.Fatal(job)
		} else if err := queue.Finish(ctx, job, "SUCCEEDED"); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("cleanup_releases_only_confirmed_bytes_and_has_owner_qualified_receipts", func(t *testing.T) {
		job := claim("ATTACHMENT_CLEANUP")
		if job.AggregateID != cancellation.ID {
			t.Fatal(job)
		}
		changed := job
		changed.OwnerID = coLocated
		if plan, err := repository.PlanCleanup(ctx, changed); fault.Code(err) != "resource_not_found" || plan.Action.ID != "" {
			t.Fatal("foreign plan", plan, err)
		}
		plan, err := repository.PlanCleanup(ctx, job)
		if err != nil || plan.Action != cancellation || len(plan.BlobIDs) != 1 || plan.OriginalKey == "" {
			t.Fatal(plan, err)
		}
		if err := repository.CompleteCleanup(ctx, job); fault.Code(err) != "state_conflict" {
			t.Fatal("cleanup completed before absence receipt", err)
		}
		before, err := repository.UsageSnapshot(ctx, status)
		if err != nil || before.Usage.ReservedBytes != 128 {
			t.Fatal(before, err)
		}
		for _, foreign := range []string{coLocated, remote} {
			if got, err := repository.ActionReceipt(ctx, foreign, cancellation.ID); fault.Code(err) != "resource_not_found" || got.ID != "" {
				t.Fatal("foreign receipt", got, err)
			}
			if got, err := repository.ClaimBlobDelete(ctx, foreign, plan.BlobIDs[0]); fault.Code(err) != "resource_not_found" || got.BlobID != "" {
				t.Fatal("foreign delete claim", got, err)
			}
		}
		deletion, err := repository.ClaimBlobDelete(ctx, owner, plan.BlobIDs[0])
		if err != nil || deletion.Key != plan.OriginalKey {
			t.Fatal(deletion, err)
		}
		changedClaim := deletion
		changedClaim.OwnerID = coLocated
		if err := repository.ConfirmBlobDeleted(ctx, changedClaim); fault.Code(err) != "state_conflict" {
			t.Fatal("foreign absence receipt", err)
		}
		for range 2 {
			if err := repository.ConfirmBlobDeleted(ctx, deletion); err != nil {
				t.Fatal(err)
			}
			if err := repository.CompleteCleanup(ctx, job); err != nil {
				t.Fatal(err)
			}
		}
		after, err := repository.UsageSnapshot(ctx, status)
		if err != nil || after.Usage.ReservedBytes != 0 || after.Revision <= before.Revision {
			t.Fatal(after, err)
		}
		if _, err := repository.UsageForMemories(ctx, status, before.Revision, nil); fault.Code(err) != "version_conflict" {
			t.Fatal("obsolete usage revision accepted", err)
		}
		if count, err := repository.UsageForMemories(ctx, status, after.Revision, []string{first.Fence.MemoryID}); err != nil || count != 0 {
			t.Fatal(count, err)
		}
		if err := queue.Finish(ctx, job, "SUCCEEDED"); err != nil {
			t.Fatal(err)
		}
		receiptJob := claim("ACTION_RECEIPT")
		receipt, err := repository.ActionReceipt(ctx, owner, receiptJob.AggregateID)
		if err != nil || !receipt.Valid() || receipt.ID != cancellation.ID || receipt.State != "COMPLETE" {
			t.Fatal(receipt, err)
		}
		if err := queue.Finish(ctx, receiptJob, "SUCCEEDED"); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("outer_commit_failure_returns_no_action_receipt_and_keeps_original_state", func(t *testing.T) {
		input := prepare()
		action := attachments.Action{ID: uuid.NewString(), Kind: "DETACH", Fence: input.Fence}
		if _, err := admins[1].Exec(ctx, `CREATE FUNCTION app.reject_lifecycle_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture commit rejected' USING ERRCODE='40001'; END; $$;
            CREATE CONSTRAINT TRIGGER lifecycle_commit AFTER INSERT ON app.attachment_actions DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.reject_lifecycle_commit()`); err != nil {
			t.Fatal(err)
		}
		receipt, err := repository.ApplyAction(ctx, action)
		if fault.Code(err) != "dependency_unavailable" || receipt.ID != "" {
			t.Fatal("uncommitted action receipt escaped", receipt, err)
		}
		if _, err := admins[1].Exec(ctx, `DROP TRIGGER lifecycle_commit ON app.attachment_actions; DROP FUNCTION app.reject_lifecycle_commit()`); err != nil {
			t.Fatal(err)
		}
		current, err := repository.Upload(ctx, owner, input.Fence.UploadID)
		if err != nil || current.State != "INITIALIZING" {
			t.Fatal("rollback lost upload", current, err)
		}
		if _, err := repository.ApplyAction(ctx, action); err != nil {
			t.Fatal("same action could not recover", err)
		}
	})
	// Canonical encrypted fixture bytes stand in for an already admitted local
	// intent. No external journal or physical S3 deletion is claimed by this case.
	intent := privacy.Intent{ID: uuid.NewString(), Producer: "media", OwnerID: owner, Generation: 1,
		Action: "MEDIA_ORIGINAL_PURGE", Targets: json.RawMessage(`{"asset_id":"` + first.Fence.AssetID + `"}`), CreatedAt: time.Now().UTC()}
	envelope, err := privacysink.Encrypt(securetoken.Keyring{Current: "fixture", Keys: map[string][]byte{"fixture": make([]byte, 32)}}, intent)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := envelope.Encode()
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO app.privacy_intents(id,owner_id,action,targets,payload_digest,envelope,envelope_hash) VALUES($1,$2,$3,$4,$5,$6,$7)`, []any{intent.ID, owner, intent.Action, intent.Targets, envelope.Digest, raw, privacy.HexHash(raw)}},
		{`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key) VALUES($1,'PRIVACY_JOURNAL','privacy_intent',$2,$3)`, []any{owner, intent.ID, "privacy:" + intent.ID}},
	} {
		if _, err := admins[1].Exec(ctx, statement.sql, statement.args...); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("journal_requires_exact_saved_bytes_owner_and_current_lease", func(t *testing.T) {
		job := claim("PRIVACY_JOURNAL")
		if job.AggregateID != intent.ID {
			t.Fatal(job)
		}
		got, err := repository.JournalEnvelope(ctx, job)
		if err != nil || !bytes.Equal(got, raw) {
			t.Fatal("persisted journal bytes changed", err)
		}
		wrong := privacy.Receipt{ID: intent.ID, Reference: strings.Repeat("a", 64)}
		if err := repository.AcknowledgePrivacy(ctx, job, wrong); fault.Code(err) != "state_conflict" {
			t.Fatal("unrelated journal receipt accepted", err)
		}
		changed := job
		changed.OwnerID = coLocated
		if body, err := repository.JournalEnvelope(ctx, changed); fault.Code(err) != "resource_not_found" || len(body) != 0 {
			t.Fatal("foreign journal body", err)
		}
		if _, err := admins[1].Exec(ctx, `UPDATE app.jobs SET lease_until=now()-interval '1 second' WHERE id=$1`, job.ID); err != nil {
			t.Fatal(err)
		}
		successor := claim("PRIVACY_JOURNAL")
		receipt := privacy.Receipt{ID: intent.ID, Reference: privacy.HexHash(raw)}
		if err := repository.AcknowledgePrivacy(ctx, job, receipt); fault.Code(err) != "state_conflict" {
			t.Fatal("old lease acknowledged journal", err)
		}
		tampered := append([]byte(" "), raw...)
		if _, err := admins[1].Exec(ctx, `UPDATE app.privacy_intents SET envelope=$2,envelope_hash=$3 WHERE id=$1`, intent.ID, tampered, privacy.HexHash(tampered)); err != nil {
			t.Fatal(err)
		}
		if body, err := repository.JournalEnvelope(ctx, successor); fault.Code(err) != "state_conflict" || len(body) != 0 {
			t.Fatal("noncanonical envelope delivered", err)
		}
		if err := repository.AcknowledgePrivacy(ctx, successor, privacy.Receipt{ID: intent.ID, Reference: privacy.HexHash(tampered)}); fault.Code(err) != "state_conflict" {
			t.Fatal("noncanonical envelope acknowledged", err)
		}
		if _, err := admins[1].Exec(ctx, `UPDATE app.privacy_intents SET envelope=$2,envelope_hash=$3 WHERE id=$1`, intent.ID, raw, receipt.Reference); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := repository.AcknowledgePrivacy(ctx, successor, receipt); err != nil {
				t.Fatal(err)
			}
		}
		state, err := repository.PrivacyOperation(ctx, owner, intent.ID)
		if err != nil || state["privacy_state"] != "DURABLE" {
			t.Fatal(state, err)
		}
		for _, id := range []string{coLocated, remote} {
			if got, err := repository.PrivacyOperation(ctx, id, intent.ID); fault.Code(err) != "resource_not_found" || got != nil {
				t.Fatal("foreign operation", got, err)
			}
		}
		if err := queue.Finish(ctx, successor, "SUCCEEDED"); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("audit_pages_are_owner_filtered_before_leaving_the_primary", func(t *testing.T) {
		id := uuid.NewString()
		if _, err := admins[1].Exec(ctx, `INSERT INTO app.audit_events(id,owner_id,action,entity_type,entity_id) VALUES($1,$2,'fixture','attachment',$3)`, id, owner, first.Fence.AssetID); err != nil {
			t.Fatal(err)
		}
		window := audit.Window{Cutoff: time.Now().Add(time.Minute), CreatedAt: time.Now().Add(time.Minute), ID: "ffffffff-ffff-ffff-ffff-ffffffffffff"}
		page, err := repository.AuditWindow(ctx, owner, window)
		if err != nil || len(page.Items) != 1 || page.Items[0].ID != id {
			t.Fatal(page, err)
		}
		for _, id := range []string{coLocated, remote} {
			if page, err := repository.AuditWindow(ctx, id, window); err != nil || len(page.Items) != 0 {
				t.Fatal("foreign audit", page, err)
			}
		}
	})
	if _, err := admins[1].Exec(ctx, `CREATE TABLE public.media_lifecycle_fixture(owner_id uuid NOT NULL,cancellation_id uuid NOT NULL,intent_id uuid NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := admins[1].Exec(ctx, `INSERT INTO public.media_lifecycle_fixture VALUES($1,$2,$3)`, owner, cancellation.ID, intent.ID); err != nil {
		t.Fatal(err)
	}
}

func TestMediaLifecycleWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_media_jobs")
	_, router := mediaRouter(t, fixture)
	repository, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := pgx.Connect(t.Context(), fixture.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	var owner, cancellation, intent string
	if err := admin.QueryRow(t.Context(), `SELECT owner_id::text,cancellation_id::text,intent_id::text FROM public.media_lifecycle_fixture`).Scan(&owner, &cancellation, &intent); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	if got, err := repository.Cancellation(t.Context(), owner, cancellation); err != nil || got.ID != cancellation {
		t.Fatal(got, err)
	}
	if got, err := repository.ActionReceipt(t.Context(), owner, cancellation); err != nil || got.State != "COMPLETE" {
		t.Fatal(got, err)
	}
	if got, err := repository.UsageSnapshot(t.Context(), mediaStatus(owner)); err != nil || got.Revision < 1 {
		t.Fatal(got, err)
	}
	if got, err := repository.PrivacyOperation(t.Context(), owner, intent); err != nil || got["privacy_state"] != "DURABLE" {
		t.Fatal(got, err)
	}
	t.Logf("Healthy Media B served cancellation, action receipt, usage and privacy operation with A physically paused in %s", time.Since(started))
}
