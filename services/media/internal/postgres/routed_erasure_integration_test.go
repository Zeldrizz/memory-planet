//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/economy"
	identity "memoryplanet/contracts/identity"
	privacy "memoryplanet/contracts/privacy"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/economy"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/storage"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

type mediaErasureFixture struct {
	repository *postgres.RoutedRepository
	queue      *postgres.RoutedJobs
	catalog    *shards.Catalog
	admins     []*pgx.Conn
	epoch      string
}

func newMediaErasureFixture(t *testing.T) mediaErasureFixture {
	t.Helper()
	return newMediaOwnedFixture(t, "mp_media_jobs", true)
}

func newMediaOwnedFixture(t *testing.T, database string, initialize bool) mediaErasureFixture {
	t.Helper()
	sql := testkit.SQLShards(t, database)
	catalog, router := mediaRouter(t, sql)
	repository, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	queue, err := postgres.NewRoutedJobs(router)
	if err != nil {
		t.Fatal(err)
	}
	f := mediaErasureFixture{repository: repository, queue: queue, catalog: catalog, epoch: sql.Epoch}
	dsns := map[string]string{}
	for _, node := range sql.Nodes {
		dsns[node.ID] = node.MigrationDSN
		if err := migrations.Apply(t.Context(), node.MigrationDSN); err != nil {
			t.Fatal(err)
		}
		if err := shards.Initialize(t.Context(), node.MigrationDSN, catalog, node.ID); err != nil {
			t.Fatal(err)
		}
		db, err := pgx.Connect(t.Context(), node.AdminDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close(context.Background()) })
		f.admins = append(f.admins, db)
	}
	if initialize {
		if err := postgres.InitializeArchiveCapacity(t.Context(), catalog, dsns, 256<<30); err != nil {
			t.Fatal(err)
		}
	}
	return f
}
func (f mediaErasureFixture) account(t *testing.T, shard string) identity.AccountStatus {
	t.Helper()
	status := mediaStatus(mediaOwner(t, f.catalog, shard))
	if err := f.repository.Provision(t.Context(), provisionMediaFixture(status, f.epoch), status); err != nil {
		t.Fatal(err)
	}
	return status
}
func (f mediaErasureFixture) claim(t *testing.T, kind string) jobs.Job {
	t.Helper()
	job, err := f.queue.Claim(t.Context(), []string{kind}, "erasure-native")
	if err != nil || job == nil {
		t.Fatal("missing exact erasure job", kind, job, err)
	}
	return *job
}
func (f mediaErasureFixture) finish(t *testing.T, job jobs.Job) {
	t.Helper()
	if err := f.queue.Finish(t.Context(), job, "SUCCEEDED"); err != nil {
		t.Fatal(err)
	}
}

// This helper exercises real routed SQL transitions with declared fixture hashes;
// it deliberately makes no claim about physical S3 bytes or an actual codec.
func (f mediaErasureFixture) image(t *testing.T, status identity.AccountStatus) (wire.Admission, processing.Asset, processing.Variant) {
	t.Helper()
	ctx := t.Context()
	r := f.repository
	input := preparation(&postgres.Store{Epoch: f.epoch}, status, 128)
	input.Kind = "IMAGE"
	input.Input.Filename = "fixture.png"
	input.Input.MIME = "image/png"
	if _, err := r.PrepareUpload(ctx, input, status); err != nil {
		t.Fatal(err)
	}
	init := f.claim(t, "UPLOAD_INIT")
	if init.AggregateID != input.Fence.UploadID {
		t.Fatal("unrelated init job", init)
	}
	if err := r.UploadInitialized(ctx, init, "erasure-multipart"); err != nil {
		t.Fatal(err)
	}
	f.finish(t, init)
	part := blob.Part{Number: 1, Bytes: 128, SHA256: strings.Repeat("a", 64), ETag: `"fixture"`}
	proof := uploads.Access{Fence: input.Fence, Mutable: true}
	if _, err := r.DeclareParts(ctx, status, proof, []blob.Part{part}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.CompleteUpload(ctx, status, proof, processing.Completion{IdempotencyKey: uuid.NewString(), SHA256: part.SHA256, Parts: []blob.Part{part}}); err != nil {
		t.Fatal(err)
	}
	completion := f.claim(t, "UPLOAD_COMPLETE")
	if err := r.UploadStored(ctx, completion); err != nil {
		t.Fatal(err)
	}
	f.finish(t, completion)
	codec := f.claim(t, "MEDIA_IMAGE")
	metadata := map[string]any{"economy_safe": true}
	if err := r.MediaVerified(ctx, codec, "image/png", metadata); err != nil {
		t.Fatal(err)
	}
	asset, err := r.MediaWork(ctx, codec)
	if err != nil {
		t.Fatal(err)
	}
	variant := processing.Variant{ID: uuid.NewString(), BlobID: uuid.NewString(), Bytes: 8, SHA256: strings.Repeat("b", 64), Role: "DISPLAY", Mime: "image/webp", Sanitized: true}
	variant.Key = "variants/" + status.ID + "/" + asset.ID + "/" + codec.LeaseToken + "/" + variant.BlobID
	thumbnail := variant
	thumbnail.ID, thumbnail.BlobID = uuid.NewString(), uuid.NewString()
	thumbnail.Key = "variants/" + status.ID + "/" + asset.ID + "/" + codec.LeaseToken + "/" + thumbnail.BlobID
	thumbnail.Role, thumbnail.Bytes, thumbnail.SHA256 = "THUMBNAIL", 4, strings.Repeat("c", 64)
	variants := []processing.Variant{variant, thumbnail}
	if err := r.ReserveVariants(ctx, codec, variants); err != nil {
		t.Fatal(err)
	}
	if err := r.PublishMedia(ctx, codec, "erasure-fixture", variants, metadata); err != nil {
		t.Fatal(err)
	}
	f.finish(t, codec)
	result, err := r.PhysicalResult(ctx, status.ID, asset.ID)
	if err != nil {
		t.Fatal(err)
	}
	return wire.Admission{ID: uuid.NewString(), Fence: input.Fence, ManifestID: result.Descriptor.ManifestID, VariantID: variant.ID, Version: 3}, asset, variant
}
func (f mediaErasureFixture) admit(t *testing.T, status identity.AccountStatus, a wire.Admission) {
	t.Helper()
	for range 2 {
		receipt, err := f.repository.ApplyEconomyCommand(t.Context(), a, status)
		_, hash := economy.Hash(a)
		if err != nil || receipt.ID != a.ID || receipt.AdmissionHash != hash || receipt.ErrorCode != "" {
			t.Fatal(receipt, err)
		}
	}
}
func (f mediaErasureFixture) due(t *testing.T, a wire.Admission) {
	t.Helper()
	// Advance only this fixture's scheduling fields; the accepted input remains immutable.
	if _, err := f.admins[1].Exec(t.Context(), `UPDATE app.economy_requests SET apply_after=now()-interval '1 second' WHERE id=$1`, a.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := f.admins[1].Exec(t.Context(), `UPDATE app.jobs SET available_at=now()-interval '1 second' WHERE kind='MEDIA_ECONOMY' AND aggregate_id=$1`, a.ID); err != nil {
		t.Fatal(err)
	}
}

func TestRoutedMediaErasure(t *testing.T) {
	f := newMediaErasureFixture(t)
	r := f.repository
	keys := securetoken.Keyring{Current: "fixture", Keys: map[string][]byte{"fixture": make([]byte, 32)}}
	owner := f.account(t, "shard-b")
	coLocated, remote := f.account(t, "shard-b"), f.account(t, "shard-a")
	t.Run("economy_waits_for_exact_approval_journal_and_intact_owned_copies", func(t *testing.T) {
		ctx := t.Context()
		a, asset, variant := f.image(t, owner)
		f.admit(t, owner, a)
		if job, err := f.queue.Claim(ctx, []string{"MEDIA_ECONOMY"}, "early"); err != nil || job != nil {
			t.Fatal("24-hour cancellation period bypassed", job, err)
		}
		f.due(t, a)
		job := f.claim(t, "MEDIA_ECONOMY")
		for _, id := range []string{coLocated.ID, remote.ID} {
			changed := job
			changed.OwnerID = id
			if work, err := r.EconomyWork(ctx, changed); fault.Code(err) != "resource_not_found" || work != nil {
				t.Fatal("foreign work", work, err)
			}
		}
		work, err := r.EconomyWork(ctx, job)
		if err != nil || work == nil || work.Admission != a || len(work.Copies) != 2 {
			t.Fatal(work, err)
		}
		mutations := []struct {
			query string
			args  []any
		}{
			{`UPDATE app.economy_requests SET owner_id=$2 WHERE id=$1`, []any{a.ID, coLocated.ID}},
			{`UPDATE app.economy_requests SET admission=jsonb_set(admission,'{version}','4'::jsonb) WHERE id=$1`, []any{a.ID}},
			{`UPDATE app.economy_commands SET receipt=jsonb_set(receipt,'{error_code}','"state_conflict"'::jsonb) WHERE id=$1`, []any{a.ID}},
		}
		for _, mutation := range mutations {
			if _, err := f.admins[1].Exec(ctx, mutation.query, mutation.args...); fault.Code(postgres.Translate(err)) != "state_conflict" {
				t.Fatal("accepted physical command is mutable", err)
			}
		}
		for range 2 {
			if err := r.BeginEconomyApply(ctx, job); err != nil {
				t.Fatal(err)
			}
		}
		application, err := r.EconomyApplication(ctx, owner.ID, a.ID)
		if err != nil || application.Admission != a || application.State != "APPLYING" {
			t.Fatal(application, err)
		}
		// A missing accepted-command ledger must not expose an application
		// merely because an independently stored request still says APPLYING.
		if _, err := f.admins[1].Exec(ctx, `CREATE TEMP TABLE erasure_command_backup AS SELECT * FROM app.economy_commands WHERE id=$1`, a.ID); err != nil {
			t.Fatal(err)
		}
		if _, err := f.admins[1].Exec(ctx, `DELETE FROM app.economy_commands WHERE id=$1`, a.ID); err != nil {
			t.Fatal(err)
		}
		if app, err := r.EconomyApplication(ctx, owner.ID, a.ID); fault.Code(err) != "dependency_unavailable" || app.Admission.ID != "" {
			t.Fatal("application without accepted receipt", app, err)
		}
		if work, err := r.EconomyWork(ctx, job); fault.Code(err) != "dependency_unavailable" || work != nil {
			t.Fatal("worker without accepted receipt", work, err)
		}
		if _, err := f.admins[1].Exec(ctx, `INSERT INTO app.economy_commands SELECT * FROM pg_temp.erasure_command_backup; DROP TABLE pg_temp.erasure_command_backup`); err != nil {
			t.Fatal(err)
		}
		_, digest := economy.Hash(a)
		approval := wire.Approval{ID: a.ID, AdmissionHash: digest, Accepted: true}
		wrong := approval
		wrong.AdmissionHash = strings.Repeat("f", 64)
		if err := r.FinishEconomyApply(ctx, job, wrong, keys); fault.Code(err) != "state_conflict" {
			t.Fatal("unrelated approval accepted", err)
		}
		for range 2 {
			if err := r.FinishEconomyApply(ctx, job, approval, keys); err != nil {
				t.Fatal(err)
			}
		}
		f.finish(t, job)
		pin := storage.Pin{ID: uuid.NewString(), Caller: "archives", OwnerID: owner.ID, RecoveryEpoch: f.epoch, BlobIDs: []string{asset.BlobID}}
		if err := r.PinBlobs(ctx, pin); err != nil {
			t.Fatal(err)
		}
		if _, err := r.ClaimBlobDelete(ctx, owner.ID, asset.BlobID); fault.Code(err) != "state_conflict" {
			t.Fatal("journal or pin bypassed", err)
		}
		journal := f.claim(t, "PRIVACY_JOURNAL")
		raw, err := r.JournalEnvelope(ctx, journal)
		if err != nil {
			t.Fatal(err)
		}
		if err := r.AcknowledgePrivacy(ctx, journal, privacy.Receipt{ID: journal.AggregateID, Reference: privacy.HexHash(raw)}); err != nil {
			t.Fatal(err)
		}
		f.finish(t, journal)
		if _, err := r.ClaimBlobDelete(ctx, owner.ID, asset.BlobID); fault.Code(err) != "state_conflict" {
			t.Fatal("active pin ignored", err)
		}
		if err := r.ReleasePin(ctx, pin); err != nil {
			t.Fatal(err)
		}
		claim, err := r.ClaimBlobDelete(ctx, owner.ID, asset.BlobID)
		if err != nil {
			t.Fatal(err)
		}
		copies, required, err := r.RetainedForDeletion(ctx, claim)
		if err != nil || !required || len(copies) != 2 {
			t.Fatal(copies, required, err)
		}
		if _, err := f.admins[1].Exec(ctx, `UPDATE app.blob_objects SET owner_id=$2 WHERE id=$1`, variant.BlobID, coLocated.ID); err != nil {
			t.Fatal(err)
		}
		copies, required, err = r.RetainedForDeletion(ctx, claim)
		if err != nil || !required || len(copies) != 0 {
			t.Fatal("foreign retained key returned", copies, required, err)
		}
		if _, err := f.admins[1].Exec(ctx, `UPDATE app.blob_objects SET owner_id=$2 WHERE id=$1`, variant.BlobID, owner.ID); err != nil {
			t.Fatal(err)
		}
		for _, health := range []string{"MISSING", "SIZE_MISMATCH"} {
			if _, err := f.admins[1].Exec(ctx, `UPDATE app.blob_objects SET health=$2 WHERE id=$1`, variant.BlobID, health); err != nil {
				t.Fatal(err)
			}
			copies, required, err = r.RetainedForDeletion(ctx, claim)
			if err != nil || !required || len(copies) != 0 {
				t.Fatal("unhealthy member silently omitted", copies, required, err)
			}
		}
		if _, err := f.admins[1].Exec(ctx, `UPDATE app.blob_objects SET health='HEALTHY' WHERE id=$1`, variant.BlobID); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := r.ConfirmBlobDeleted(ctx, claim); err != nil {
				t.Fatal(err)
			}
		}
		snapshot, err := r.UsageSnapshot(ctx, owner)
		if err != nil || snapshot.Usage.CommittedBytes != 12 {
			t.Fatal("incorrect retained-byte charge", snapshot, err)
		}
		result, err := r.PhysicalResult(ctx, owner.ID, asset.ID)
		if err != nil || result.Descriptor.OriginalAvailable || result.Descriptor.SourceQuality != "OPTIMIZED" {
			t.Fatal(result, err)
		}
	})
	t.Run("failed_verification_keeps_original_and_never_admits_a_purge", func(t *testing.T) {
		ctx := t.Context()
		a, asset, _ := f.image(t, owner)
		f.admit(t, owner, a)
		f.due(t, a)
		job := f.claim(t, "MEDIA_ECONOMY")
		if err := r.FailEconomy(ctx, job, "retained_copy_integrity_failed"); err != nil {
			t.Fatal(err)
		}
		if work, err := r.EconomyWork(ctx, job); err != nil || work != nil {
			t.Fatal(work, err)
		}
		if _, err := r.ClaimBlobDelete(ctx, owner.ID, asset.BlobID); fault.Code(err) != "state_conflict" {
			t.Fatal("failed verification retired original", err)
		}
		f.finish(t, job)
	})
	var deleted identity.DeleteCommand
	t.Run("account_cleanup_requires_workflow_receipts_and_rejects_an_expired_lease", func(t *testing.T) {
		ctx := t.Context()
		active := f.account(t, "shard-b")
		_, asset, variant := f.image(t, active)
		pending := preparation(&postgres.Store{Epoch: f.epoch}, active, 64)
		if _, err := r.PrepareUpload(ctx, pending, active); err != nil {
			t.Fatal(err)
		}
		pin := storage.Pin{ID: uuid.NewString(), Caller: "archives", OwnerID: active.ID, RecoveryEpoch: f.epoch, BlobIDs: []string{asset.BlobID}}
		if err := r.PinBlobs(ctx, pin); err != nil {
			t.Fatal(err)
		}
		status := active
		status.State = "DELETING"
		status.Generation++
		status.Version++
		deleted = identity.DeleteCommand{WorkflowID: uuid.NewString(), OwnerID: active.ID, Generation: status.Generation, RecoveryEpoch: f.epoch}
		for range 2 {
			if receipt, err := r.FenceAccount(ctx, deleted, status); err != nil || !receipt.Fenced || receipt.Complete {
				t.Fatal(receipt, err)
			}
		}
		if _, err := r.PrepareUpload(ctx, preparation(&postgres.Store{Epoch: f.epoch}, active, 64), active); fault.Code(err) != "state_conflict" {
			t.Fatal("tombstone bypassed", err)
		}
		if job, err := f.queue.Claim(ctx, []string{"ACCOUNT_CLEANUP"}, "before-proof"); err != nil || job != nil {
			t.Fatal("cleanup before journal", job, err)
		}
		proof := identity.DeleteProof{Command: deleted, JournalReference: strings.Repeat("a", 64)}
		for range 2 {
			if err := r.AdmitAccountCleanup(ctx, proof); err != nil {
				t.Fatal(err)
			}
		}
		wrong := proof
		wrong.JournalReference = strings.Repeat("b", 64)
		if err := r.AdmitAccountCleanup(ctx, wrong); fault.Code(err) != "state_conflict" {
			t.Fatal("mutable account proof", err)
		}
		job := f.claim(t, "ACCOUNT_CLEANUP")
		changed := job
		changed.OwnerID = coLocated.ID
		if plan, err := r.PlanAccountCleanup(ctx, changed); fault.Code(err) != "resource_not_found" || len(plan.Blobs) != 0 {
			t.Fatal("foreign account plan", plan, err)
		}
		plan, err := r.PlanAccountCleanup(ctx, job)
		if err != nil || len(plan.Blobs) != 4 {
			t.Fatal(plan, err)
		}
		if _, err := r.ClaimBlobDelete(ctx, active.ID, asset.BlobID); fault.Code(err) != "state_conflict" {
			t.Fatal("pinned account object deleted", err)
		}
		if err := r.ReleasePin(ctx, pin); err != nil {
			t.Fatal(err)
		}
		original, err := r.ClaimBlobDelete(ctx, active.ID, asset.BlobID)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.admins[1].Exec(ctx, `UPDATE app.jobs SET lease_until=now()-interval '1 second' WHERE id=$1`, job.ID); err != nil {
			t.Fatal(err)
		}
		successor := f.claim(t, "ACCOUNT_CLEANUP")
		if err := r.ConfirmAccountBlobDeleted(ctx, job, original); fault.Code(err) != "state_conflict" {
			t.Fatal("old account lease accepted", err)
		}
		var state string
		var committed int64
		if err := f.admins[1].QueryRow(ctx, `SELECT b.state,q.committed_bytes FROM app.blob_objects b JOIN app.storage_accounts q ON q.owner_id=b.owner_id WHERE b.id=$1`, asset.BlobID).Scan(&state, &committed); err != nil || state != "DELETE_CLAIMED" || committed != 140 {
			t.Fatal("stale lease released bytes through inner commit", state, committed, err)
		}
		for _, object := range plan.Blobs {
			claim, err := r.ClaimBlobDelete(ctx, active.ID, object.ID)
			if err != nil {
				t.Fatal(err)
			}
			if err := r.ConfirmBlobDeleted(ctx, claim); err != nil {
				t.Fatal(err)
			}
		}
		if complete, err := r.FinishAccountCleanup(ctx, successor); err != nil || complete {
			t.Fatal("generic absence receipts completed account", complete, err)
		}
		var reserved int64
		if err := f.admins[1].QueryRow(ctx, `SELECT reserved_bytes FROM app.storage_accounts WHERE owner_id=$1`, active.ID).Scan(&reserved); err != nil || reserved != 64 {
			t.Fatal("reservation released before workflow receipts", reserved, err)
		}
		for _, object := range plan.Blobs {
			claim, err := r.ClaimBlobDelete(ctx, active.ID, object.ID)
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if err := r.ConfirmAccountBlobDeleted(ctx, successor, claim); err != nil {
					t.Fatal(err)
				}
			}
		}
		for range 2 {
			if complete, err := r.FinishAccountCleanup(ctx, successor); err != nil || !complete {
				t.Fatal(complete, err)
			}
		}
		f.finish(t, successor)
		if receipt, err := r.FenceAccount(ctx, deleted, status); err != nil || !receipt.Complete {
			t.Fatal(receipt, err)
		}
		if err := r.Provision(ctx, provisionMediaFixture(active, f.epoch), active); fault.Code(err) != "state_conflict" {
			t.Fatal("late provisioning resurrected storage", err)
		}
		if _, err := r.ClaimBlobDelete(ctx, coLocated.ID, variant.BlobID); fault.Code(err) != "resource_not_found" {
			t.Fatal("foreign deleted-blob receipt", err)
		}
	})
	t.Run("failed_outer_commit_exposes_no_account_fence", func(t *testing.T) {
		ctx := t.Context()
		active := f.account(t, "shard-b")
		status := active
		status.State = "DELETING"
		status.Generation++
		status.Version++
		command := identity.DeleteCommand{WorkflowID: uuid.NewString(), OwnerID: active.ID, Generation: status.Generation, RecoveryEpoch: f.epoch}
		if _, err := f.admins[1].Exec(ctx, `CREATE FUNCTION app.reject_erasure_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture commit rejected' USING ERRCODE='40001'; END; $$;
            CREATE CONSTRAINT TRIGGER erasure_commit AFTER INSERT ON app.account_deletions DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.reject_erasure_commit()`); err != nil {
			t.Fatal(err)
		}
		receipt, err := r.FenceAccount(ctx, command, status)
		if fault.Code(err) != "dependency_unavailable" || receipt.Fenced || receipt.OwnerID != "" {
			t.Fatal("uncommitted fence escaped", receipt, err)
		}
		if _, err := f.admins[1].Exec(ctx, `DROP TRIGGER erasure_commit ON app.account_deletions; DROP FUNCTION app.reject_erasure_commit()`); err != nil {
			t.Fatal(err)
		}
		if snapshot, err := r.UsageSnapshot(ctx, active); err != nil || snapshot.Revision < 1 {
			t.Fatal("rollback lost active account", snapshot, err)
		}
	})
	healthy := f.account(t, "shard-b")
	a, _, _ := f.image(t, healthy)
	f.admit(t, healthy, a)
	f.due(t, a)
	if _, err := f.admins[1].Exec(t.Context(), `CREATE TABLE public.media_erasure_fixture(owner_id uuid NOT NULL,economy_id uuid NOT NULL,deleted_owner uuid NOT NULL,deleted_workflow uuid NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.admins[1].Exec(t.Context(), `INSERT INTO public.media_erasure_fixture VALUES($1,$2,$3,$4)`, healthy.ID, a.ID, deleted.OwnerID, deleted.WorkflowID); err != nil {
		t.Fatal(err)
	}
}

func TestMediaErasureWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_media_jobs")
	_, router := mediaRouter(t, fixture)
	r, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	queue, err := postgres.NewRoutedJobs(router)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := pgx.Connect(t.Context(), fixture.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	var owner, id, deleted, workflow string
	if err := admin.QueryRow(t.Context(), `SELECT owner_id::text,economy_id::text,deleted_owner::text,deleted_workflow::text FROM public.media_erasure_fixture`).Scan(&owner, &id, &deleted, &workflow); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	job, err := queue.Claim(t.Context(), []string{"MEDIA_ECONOMY"}, "healthy-erasure")
	if err != nil || job == nil || job.OwnerID != owner || job.AggregateID != id {
		t.Fatal(job, err)
	}
	work, err := r.EconomyWork(t.Context(), *job)
	if err != nil || work == nil || len(work.Copies) != 2 {
		t.Fatal(work, err)
	}
	if err := r.BeginEconomyApply(t.Context(), *job); err != nil {
		t.Fatal(err)
	}
	if err := r.FailEconomy(t.Context(), *job, "asset_changed"); err != nil {
		t.Fatal(err)
	}
	if err := queue.Finish(t.Context(), *job, "SUCCEEDED"); err != nil {
		t.Fatal(err)
	}
	command := identity.DeleteCommand{WorkflowID: workflow, OwnerID: deleted, Generation: 2, RecoveryEpoch: fixture.Epoch}
	status := mediaStatus(deleted)
	status.State = "DELETING"
	status.Generation = 2
	status.Version = 2
	if receipt, err := r.FenceAccount(t.Context(), command, status); err != nil || !receipt.Complete {
		t.Fatal(receipt, err)
	}
	t.Logf("Healthy Media B ran economy work and replayed completed account deletion with A physically paused in %s", time.Since(started))
}
