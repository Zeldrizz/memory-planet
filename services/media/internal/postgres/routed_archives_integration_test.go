//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	archive "memoryplanet/contracts/archives"
	attachments "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/testkit"
)

func TestRoutedMediaArchives(t *testing.T) {
	f := newMediaErasureFixture(t)
	r, ctx := f.repository, t.Context()
	other := f.account(t, "shard-b")
	// Only the test setup seeds an owner-local reservation. Global deployment
	// admission is a separate protocol; this case does not claim to verify it.
	reserve := func(status identity.AccountStatus, kind string) archive.Workflow {
		t.Helper()
		local := &postgres.Store{Pool: f.admins[1], Epoch: f.epoch}
		q := archiveRequest(local, status, 1024)
		q.Kind = kind
		if _, err := local.ReserveArchive(ctx, q, status); err != nil {
			t.Fatal(err)
		}
		return q.Workflow
	}
	var retained archive.Workflow
	var retainedOutput archive.Output
	t.Run("export_keeps_owner_and_attempt_binding_through_commit_recovery", func(t *testing.T) {
		status := f.account(t, "shard-b")
		w := reserve(status, "EXPORT")
		q := archive.OutputRequest{Workflow: w, Bytes: 512, SHA256: strings.Repeat("d", 64)}
		output, err := r.AllocateArchiveOutput(ctx, q, status)
		if err != nil {
			t.Fatal(err)
		}
		if repeated, err := r.AllocateArchiveOutput(ctx, q, status); err != nil || repeated != output {
			t.Fatal(repeated, err)
		}
		if _, err := f.admins[1].Exec(ctx, `CREATE FUNCTION app.reject_archive_commit() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'fixture commit rejected' USING ERRCODE='40001';END;$$;
            CREATE CONSTRAINT TRIGGER archive_commit AFTER INSERT ON app.archive_writes DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.reject_archive_commit()`); err != nil {
			t.Fatal(err)
		}
		failed, err := r.BeginArchiveWrite(ctx, w, output.ID, 512, status)
		if fault.Code(err) != "dependency_unavailable" || failed.ID != "" || failed.Key != "" || failed.Allowed {
			t.Fatal("uncommitted write escaped", failed, err)
		}
		if _, err := f.admins[1].Exec(ctx, `DROP TRIGGER archive_commit ON app.archive_writes;DROP FUNCTION app.reject_archive_commit()`); err != nil {
			t.Fatal(err)
		}
		write, err := r.BeginArchiveWrite(ctx, w, output.ID, 512, status)
		if err != nil || !write.Allowed {
			t.Fatal(write, err)
		}
		changed := write
		changed.Workflow.OwnerID = other.ID
		if err := r.FinishArchiveWrite(ctx, changed, true); fault.Code(err) != "state_conflict" {
			t.Fatal("same-primary foreign completion", err)
		}
		for range 2 {
			if err := r.FinishArchiveWrite(ctx, write, true); err != nil {
				t.Fatal(err)
			}
		}
		output, err = r.PublishArchiveOutput(ctx, write, status)
		if err != nil || !output.Ready {
			t.Fatal(output, err)
		}
		if receipt, err := r.RetainArchive(ctx, w, status); err != nil || !receipt.Complete || receipt.Closed {
			t.Fatal(receipt, err)
		}
		content, err := r.ArchiveDownload(ctx, w, output.ID, status)
		if err != nil || content.Bytes != 512 || content.Key == "" {
			t.Fatal(content, err)
		}
		foreign := w
		foreign.OwnerID = other.ID
		if content, err := r.ArchiveDownload(ctx, foreign, output.ID, other); err == nil || content.Key != "" {
			t.Fatal("foreign download", content, err)
		}
		closing := w
		closing.Generation++
		if receipt, err := r.CloseArchive(ctx, closing, status); err != nil || receipt.Complete {
			t.Fatal(receipt, err)
		}
		ids, err := r.ArchiveGarbage(ctx, closing)
		if err != nil || len(ids) != 1 || ids[0] != output.ID {
			t.Fatal(ids, err)
		}
		claim, err := r.ClaimBlobDelete(ctx, status.ID, output.ID)
		if err != nil {
			t.Fatal(err)
		}
		if err := r.ConfirmBlobDeleted(ctx, claim); err != nil {
			t.Fatal(err)
		}
		if receipt, err := r.CloseArchive(ctx, closing, status); err != nil || !receipt.Complete {
			t.Fatal(receipt, err)
		}
		if content, err := r.ArchiveDownload(ctx, w, output.ID, status); err == nil || content.Key != "" {
			t.Fatal("closed content", content, err)
		}
		// A second independent result is retained for the physically paused-A phase.
		retained = reserve(status, "EXPORT")
		q.Workflow = retained
		retainedOutput, err = r.AllocateArchiveOutput(ctx, q, status)
		if err != nil {
			t.Fatal(err)
		}
		write, err = r.BeginArchiveWrite(ctx, retained, retainedOutput.ID, 512, status)
		if err != nil {
			t.Fatal(err)
		}
		retainedOutput, err = r.PublishArchiveOutput(ctx, write, status)
		if err != nil {
			t.Fatal(err)
		}
	})
	t.Run("source_pins_and_estimates_use_only_the_selected_owner", func(t *testing.T) {
		status := f.account(t, "shard-b")
		admitted, _, _ := f.image(t, status)
		w := reserve(status, "EXPORT")
		estimate, err := r.EstimateArchive(ctx, archive.EstimateRequest{Workflow: w, Slots: []attachments.Fence{admitted.Fence}}, status)
		if err != nil || estimate.Bytes != 128 {
			t.Fatal(estimate, err)
		}
		source, err := r.ResolveArchiveSource(ctx, archive.SourceRequest{Workflow: w, Slot: archive.Slot{Fence: admitted.Fence}}, status)
		if err != nil || source.PinID == "" || source.Bytes != 128 {
			t.Fatal(source, err)
		}
		content, err := r.ArchiveSourceContent(ctx, archive.SourceQuery{Workflow: w, PinID: source.PinID}, status)
		if err != nil || content.Physical.Key == "" || content.Source != source {
			t.Fatal(content, err)
		}
		foreign := w
		foreign.OwnerID = other.ID
		if content, err := r.ArchiveSourceContent(ctx, archive.SourceQuery{Workflow: foreign, PinID: source.PinID}, other); err == nil || content.Physical.Key != "" {
			t.Fatal("foreign pin", content, err)
		}
		if receipt, err := r.RetainArchive(ctx, w, status); err != nil || !receipt.Complete {
			t.Fatal(receipt, err)
		}
		if content, err := r.ArchiveSourceContent(ctx, archive.SourceQuery{Workflow: w, PinID: source.PinID}, status); err == nil || content.Physical.Key != "" {
			t.Fatal("released pin readable", content, err)
		}
	})
	t.Run("temporary_source_uses_the_owned_multipart_pipeline", func(t *testing.T) {
		status := f.account(t, "shard-b")
		w := reserve(status, "IMPORT")
		q := archive.ImportSourceRequest{Workflow: w, UploadID: uuid.NewString(), Filename: "library.zip", Bytes: 128, MIME: "application/zip", SHA256: strings.Repeat("a", 64)}
		initial, err := r.PrepareImportSource(ctx, q, status)
		if err != nil || initial.OwnerID != status.ID || initial.AssetID != "" {
			t.Fatal(initial, err)
		}
		if current, err := r.ImportSourceUpload(ctx, w, status); err != nil || current.ID != initial.ID {
			t.Fatal(current, err)
		}
		if workflow, err := r.ImportWorkflow(ctx, status.ID, initial.ID); err != nil || workflow == nil || *workflow != w {
			t.Fatal(workflow, err)
		}
		if workflow, err := r.ImportWorkflow(ctx, other.ID, initial.ID); err == nil || workflow != nil {
			t.Fatal("foreign source classification", workflow, err)
		}
		job := f.claim(t, "UPLOAD_INIT")
		if job.AggregateID != initial.ID {
			t.Fatal(job)
		}
		if err := r.UploadInitialized(ctx, job, "archive-native"); err != nil {
			t.Fatal(err)
		}
		f.finish(t, job)
		proof := uploads.Access{Archive: &w, Mutable: true, Fence: attachments.Fence{OwnerID: status.ID, UploadID: initial.ID, OwnerGeneration: status.Generation, RecoveryEpoch: f.epoch}}
		part := blob.Part{Number: 1, Bytes: 128, SHA256: q.SHA256, ETag: "native-part"}
		if _, err := r.DeclareParts(ctx, status, proof, []blob.Part{part}); err != nil {
			t.Fatal(err)
		}
		if _, err := r.CompleteUpload(ctx, status, proof, processing.Completion{IdempotencyKey: uuid.NewString(), Parts: []blob.Part{part}, SHA256: q.SHA256}); err != nil {
			t.Fatal(err)
		}
		job = f.claim(t, "UPLOAD_COMPLETE")
		if err := r.UploadStored(ctx, job); err != nil {
			t.Fatal(err)
		}
		f.finish(t, job)
		if content, err := r.ImportSourceContent(ctx, w, status); err != nil || content.Bytes != 128 || content.SHA256 != q.SHA256 {
			t.Fatal(content, err)
		}
		closing := w
		closing.Generation++
		if receipt, err := r.CloseArchive(ctx, closing, status); err != nil || receipt.Complete {
			t.Fatal(receipt, err)
		}
		if current, err := r.PrepareImportSource(ctx, q, status); err == nil || current.ID != "" {
			t.Fatal("closed source recreated", current, err)
		}
	})
	t.Run("ordinary_file_budget_transfers_once_and_publication_survives_retry", func(t *testing.T) {
		status := f.account(t, "shard-b")
		w := reserve(status, "IMPORT")
		file := archive.ImportFileInput{Key: uuid.NewString(), Filename: "note.txt", Bytes: 128, MIME: "application/octet-stream", SHA256: strings.Repeat("b", 64)}
		q := archive.ImportBudgetRequest{Workflow: w, ItemKey: uuid.NewString(), Files: []archive.ImportFileInput{file}}
		for range 2 {
			if receipt, err := r.ReserveImportItem(ctx, q, status); err != nil || receipt.Bytes != 128 {
				t.Fatal(receipt, err)
			}
		}
		in := preparation(&postgres.Store{Epoch: f.epoch}, status, 128)
		in.Input = archiveio.FileInput(file)
		in.Import = &archive.ImportFileRef{Workflow: w, ItemKey: q.ItemKey, FileKey: file.Key}
		if _, err := r.PrepareUpload(ctx, in, status); err != nil {
			t.Fatal(err)
		}
		attempt := uuid.NewString()
		write, err := r.BeginImportFileWrite(ctx, in, attempt, 128, status)
		if err != nil || !write.Allowed {
			t.Fatal(write, err)
		}
		if repeated, err := r.BeginImportFileWrite(ctx, in, attempt, 128, status); err != nil || repeated.Allowed || repeated.ID != write.ID {
			t.Fatal(repeated, err)
		}
		if err := r.FinishImportFileWrite(ctx, write, true); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if receipt, err := r.PublishImportFile(ctx, write, status); err != nil || !receipt.Stored || receipt.AssetID != in.Fence.AssetID {
				t.Fatal(receipt, err)
			}
		}
		job := f.claim(t, "MEDIA_ATTACHMENT")
		if job.AggregateID != in.Fence.AssetID {
			t.Fatal(job)
		}
		asset, err := r.MediaWork(ctx, job)
		if err != nil {
			t.Fatal(err)
		}
		if err := r.MediaVerified(ctx, job, file.MIME, map[string]any{}); err != nil {
			t.Fatal(err)
		}
		variants := []processing.Variant{{ID: uuid.NewString(), BlobID: asset.BlobID,
			Key: asset.Key, Role: "DOWNLOAD", Mime: file.MIME, Bytes: asset.Bytes, SHA256: asset.SHA256}}
		if err := r.PublishMedia(ctx, job, "archive-native", variants, map[string]any{}); err != nil {
			t.Fatal(err)
		}
		f.finish(t, job)
		if receipt, err := r.RetainArchive(ctx, w, status); err != nil || !receipt.Complete {
			t.Fatal(receipt, err)
		}
		for range 2 {
			if err := r.ResumeImport(ctx, w, status); err != nil {
				t.Fatal(err)
			}
		}
		usage, err := r.UsageSnapshot(ctx, status)
		if err != nil || usage.Usage.CommittedBytes != 128 || usage.Usage.ReservedBytes != 0 {
			t.Fatal(usage, err)
		}
	})
	if retained.ID == "" || retainedOutput.ID == "" {
		t.Fatal("paused-primary archive fixture missing")
	}
	if _, err := f.admins[1].Exec(ctx, `CREATE TABLE public.media_archive_fixture(owner_id uuid NOT NULL,workflow_id uuid NOT NULL,output_id uuid NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.admins[1].Exec(ctx, `INSERT INTO public.media_archive_fixture VALUES($1,$2,$3)`, retained.OwnerID, retained.ID, retainedOutput.ID); err != nil {
		t.Fatal(err)
	}
	t.Log("Owner-local archive SQL, write fences, pins, import sources, item quota, immutable publication and outer-COMMIT failure tested on two TLS primaries; no physical S3 or global capacity claim")
}

func TestMediaArchivesWithUnrelatedPausedPrimary(t *testing.T) {
	sql := testkit.SQLShards(t, "mp_media_jobs")
	_, router := mediaRouter(t, sql)
	r, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := pgx.Connect(t.Context(), sql.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	w := archive.Workflow{Kind: "EXPORT", Generation: 1, OwnerGeneration: 1, RecoveryEpoch: sql.Epoch}
	var output string
	if err := admin.QueryRow(t.Context(), `SELECT owner_id::text,workflow_id::text,output_id::text FROM public.media_archive_fixture`).Scan(&w.OwnerID, &w.ID, &output); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	content, err := r.ArchiveDownload(ctx, w, output, mediaStatus(w.OwnerID))
	if err != nil || content.Bytes != 512 || content.Key == "" {
		t.Fatal(content, err)
	}
	t.Logf("Healthy archive B read independently with physical A paused in %s", time.Since(started))
}
