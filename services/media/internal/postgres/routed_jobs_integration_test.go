//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/storagewrite"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func TestRoutedMediaJobs(t *testing.T) {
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
	a, b := mediaOwner(t, catalog, "shard-a"), "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	other := mediaOwner(t, catalog, "shard-b")
	for _, id := range []string{a, b, other} {
		status := mediaStatus(id)
		command := provisionMediaFixture(status, fixture.Epoch)
		if err := repository.Provision(ctx, command, status); err != nil {
			t.Fatal(err)
		}
	}
	prepare := func(owner string) wire.Preparation {
		t.Helper()
		input := preparation(&postgres.Store{Epoch: fixture.Epoch}, mediaStatus(owner), 128)
		if _, err := repository.PrepareUpload(ctx, input, mediaStatus(owner)); err != nil {
			t.Fatal(err)
		}
		return input
	}
	claim := func(kind string) jobs.Job {
		t.Helper()
		job, err := queue.Claim(ctx, []string{kind}, "media-native")
		if err != nil || job == nil {
			t.Fatal("missing routed job", kind, job, err)
		}
		return *job
	}
	t.Run("transfer_processing_quota_and_outbox_form_one_owner_chain", func(t *testing.T) {
		input := prepare(b)
		initial := claim("UPLOAD_INIT")
		if alive, err := queue.Heartbeat(ctx, initial); err != nil || !alive {
			t.Fatal(alive, err)
		}
		upload, err := repository.Upload(ctx, b, input.Fence.UploadID)
		if err != nil {
			t.Fatal(err)
		}
		var writes int
		writer := storagewrite.Writer{Repository: repository}
		err = writer.Do(ctx, initial, upload.Key, func(call context.Context) error {
			writes++
			var open bool
			if err := admins[1].QueryRow(call, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE usename='mp_media_runtime' AND datname=current_database() AND xact_start IS NOT NULL)`).Scan(&open); err != nil || open {
				t.Fatal("SQL held across external write", open, err)
			}
			var durable bool
			if err := admins[1].QueryRow(call, `SELECT EXISTS(SELECT 1 FROM app.storage_writes WHERE job_id=$1 AND state='IN_FLIGHT')`, initial.ID).Scan(&durable); err != nil || !durable {
				t.Fatal("write began before durable fence", durable, err)
			}
			return nil
		})
		if err != nil || writes != 1 {
			t.Fatal(err, writes)
		}
		for range 2 {
			if err := repository.UploadInitialized(ctx, initial, "native-multipart"); err != nil {
				t.Fatal(err)
			}
		}
		if err := queue.Finish(ctx, initial, "SUCCEEDED"); err != nil {
			t.Fatal(err)
		}
		proof := wire.Access{Fence: input.Fence, Mutable: true}
		part := blob.Part{Number: 1, Bytes: 128, SHA256: strings.Repeat("a", 64), ETag: `"native-part"`}
		if _, err := repository.DeclareParts(ctx, mediaStatus(b), proof, []blob.Part{part}); err != nil {
			t.Fatal(err)
		}
		completion := processing.Completion{IdempotencyKey: uuid.NewString(), SHA256: part.SHA256, Parts: []blob.Part{part}}
		for range 2 {
			if _, err := repository.CompleteUpload(ctx, mediaStatus(b), proof, completion); err != nil {
				t.Fatal(err)
			}
		}
		complete := claim("UPLOAD_COMPLETE")
		for range 2 {
			if err := repository.UploadStored(ctx, complete); err != nil {
				t.Fatal(err)
			}
		}
		var beforeCodec bool
		err = admins[1].QueryRow(ctx, `SELECT q.reserved_bytes=0 AND q.committed_bytes=$3
			AND u.state='STORED' AND u.reservation_settled AND a.state='VERIFYING'
			AND NOT a.original_available AND b.state='RESERVED' AND b.accounted_bytes=$3
			AND (SELECT count(*) FROM app.jobs j WHERE j.kind='MEDIA_ATTACHMENT' AND j.aggregate_id=a.id)=1
			FROM app.upload_sessions u JOIN app.storage_accounts q ON q.owner_id=u.owner_id
			JOIN app.physical_assets a ON a.id=u.asset_id JOIN app.blob_objects b ON b.id=u.blob_id
			WHERE q.owner_id=$1 AND u.id=$2`, b, input.Fence.UploadID, input.Input.Bytes).Scan(&beforeCodec)
		if err != nil || !beforeCodec {
			t.Fatal("STORED did not settle once and fence the original until verification", err)
		}
		if err := queue.Finish(ctx, complete, "SUCCEEDED"); err != nil {
			t.Fatal(err)
		}
		process := claim("MEDIA_ATTACHMENT")
		asset, err := repository.MediaWork(ctx, process)
		if err != nil || asset.OwnerID != b || asset.ID != input.Fence.AssetID {
			t.Fatal(asset, err)
		}
		if err := repository.MediaVerified(ctx, process, "application/octet-stream", map[string]any{}); err != nil {
			t.Fatal(err)
		}
		variants := []processing.Variant{{ID: uuid.NewString(), BlobID: asset.BlobID, Key: asset.Key, Bytes: asset.Bytes, SHA256: asset.SHA256, Role: "DOWNLOAD", Mime: "application/octet-stream"}}
		for range 2 {
			if err := repository.PublishMedia(ctx, process, "native-v1", variants, map[string]any{}); err != nil {
				t.Fatal(err)
			}
		}
		result, err := repository.PhysicalResult(ctx, b, asset.ID)
		if err != nil || result.State != "READY" || len(result.Descriptor.Variants) != 1 || !result.Descriptor.OriginalAvailable {
			t.Fatal(result, err)
		}
		var reserved, committed int64
		var events int
		if err := admins[1].QueryRow(ctx, `SELECT reserved_bytes,committed_bytes,(SELECT count(*) FROM runtime.outbox WHERE convert_from(envelope,'UTF8')::jsonb->>'aggregate_id'=$2)
          FROM app.storage_accounts WHERE owner_id=$1`, b, asset.ID).Scan(&reserved, &committed, &events); err != nil || reserved != 0 || committed != 128 || events != 3 {
			t.Fatal("quota or results applied twice", reserved, committed, events, err)
		}
		if err := queue.Finish(ctx, process, "SUCCEEDED"); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("immutable_cohort_blocks_owner_and_resource_substitution", func(t *testing.T) {
		input := prepare(b)
		job := claim("UPLOAD_INIT")
		for _, id := range []string{a, other} {
			changed := job
			changed.OwnerID = id
			if alive, err := queue.Heartbeat(ctx, changed); fault.Code(err) != "resource_not_found" || alive {
				t.Fatal("wrong owner heartbeat", alive, err)
			}
			if err := repository.UploadInitialized(ctx, changed, "other-multipart"); fault.Code(err) != "resource_not_found" {
				t.Fatal("wrong owner initialized upload", err)
			}
		}
		changed := job
		changed.AggregateID = uuid.NewString()
		if err := queue.Finish(ctx, changed, "SUCCEEDED"); fault.Code(err) != "state_conflict" {
			t.Fatal("changed resource accepted", err)
		}
		if id, err := repository.BeginStorageWrite(ctx, changed, "irrelevant"); fault.Code(err) != "state_conflict" || id != "" {
			t.Fatal("changed resource opened a write", id, err)
		}
		if _, err := admins[1].Exec(ctx, `UPDATE app.jobs SET owner_id=$2 WHERE id=$1`, job.ID, other); fault.Code(postgres.Translate(err)) != "state_conflict" {
			t.Fatal("SQL can redirect a job", err)
		}
		if u, err := repository.Upload(ctx, b, input.Fence.UploadID); err != nil || u.State != "INITIALIZING" {
			t.Fatal(u, err)
		}
		if err := queue.Finish(ctx, job, "CANCELLED"); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("reclaim_fences_old_leases_and_keeps_attempt_history", func(t *testing.T) {
		prepare(b)
		first := claim("UPLOAD_INIT")
		if _, err := admins[1].Exec(ctx, `UPDATE app.jobs SET lease_until=now()-interval '1 second' WHERE id=$1`, first.ID); err != nil {
			t.Fatal(err)
		}
		second := claim("UPLOAD_INIT")
		if second.ID != first.ID || second.Attempt != 2 || second.LeaseToken == first.LeaseToken {
			t.Fatal(first, second)
		}
		if err := repository.UploadInitialized(ctx, first, "old-lease"); fault.Code(err) != "state_conflict" {
			t.Fatal("expired worker changed a transfer", err)
		}
		if alive, err := queue.Heartbeat(ctx, first); err != nil || alive {
			t.Fatal(alive, err)
		}
		if err := queue.Finish(ctx, first, "SUCCEEDED"); err != nil {
			t.Fatal(err)
		}
		if alive, err := queue.Heartbeat(ctx, second); err != nil || !alive {
			t.Fatal("old completion consumed new lease", alive, err)
		}
		if err := queue.Fail(ctx, second, "dependency_unavailable", false, 0); err != nil {
			t.Fatal(err)
		}
		third := claim("UPLOAD_INIT")
		if third.ID != first.ID || third.Attempt != 3 {
			t.Fatal(third)
		}
		if err := queue.Finish(ctx, third, "CANCELLED"); err != nil {
			t.Fatal(err)
		}
		var count, open int
		if err := admins[1].QueryRow(ctx, `SELECT count(*),count(*) FILTER(WHERE finished_at IS NULL) FROM app.job_attempts WHERE job_id=$1`, first.ID).Scan(&count, &open); err != nil || count != 3 || open != 0 {
			t.Fatal(count, open, err)
		}
	})
	t.Run("exhaustion_does_not_hide_the_next_ready_job", func(t *testing.T) {
		prepare(b)
		expired := claim("UPLOAD_INIT")
		if _, err := admins[1].Exec(ctx, `UPDATE app.jobs SET max_attempts=attempt_count,lease_until=now()-interval '1 second' WHERE id=$1`, expired.ID); err != nil {
			t.Fatal(err)
		}
		next := prepare(b)
		job := claim("UPLOAD_INIT")
		if job.ID == expired.ID || job.AggregateID != next.Fence.UploadID {
			t.Fatal("exhausted head hid ready work", job)
		}
		if err := queue.Finish(ctx, job, "CANCELLED"); err != nil {
			t.Fatal(err)
		}
		var state string
		var open int
		if err := admins[1].QueryRow(ctx, `SELECT state,(SELECT count(*) FROM app.job_attempts WHERE job_id=$1 AND finished_at IS NULL) FROM app.jobs WHERE id=$1`, expired.ID).Scan(&state, &open); err != nil || state != "FAILED" || open != 0 {
			t.Fatal(state, open, err)
		}
	})
	t.Run("one_job_cannot_be_claimed_by_two_workers", func(t *testing.T) {
		next := prepare(b)
		var wg sync.WaitGroup
		results := make(chan *jobs.Job, 2)
		failures := make(chan error, 2)
		for range 2 {
			wg.Go(func() {
				job, err := queue.Claim(ctx, []string{"UPLOAD_INIT"}, "media-concurrent")
				results <- job
				failures <- err
			})
		}
		wg.Wait()
		close(results)
		close(failures)
		for err := range failures {
			if err != nil {
				t.Fatal(err)
			}
		}
		claimed := 0
		for job := range results {
			if job != nil {
				claimed++
				if job.AggregateID != next.Fence.UploadID {
					t.Fatal(job)
				}
				if err := queue.Finish(ctx, *job, "CANCELLED"); err != nil {
					t.Fatal(err)
				}
			}
		}
		if claimed != 1 {
			t.Fatal("job was claimed twice", claimed)
		}
	})
	t.Run("cancelled_external_write_retains_uncertain_evidence", func(t *testing.T) {
		input := prepare(b)
		job := claim("UPLOAD_INIT")
		upload, err := repository.Upload(ctx, b, input.Fence.UploadID)
		if err != nil {
			t.Fatal(err)
		}
		cancelled, cancel := context.WithCancel(ctx)
		err = (storagewrite.Writer{Repository: repository}).Do(cancelled, job, upload.Key, func(context.Context) error { cancel(); return context.Canceled })
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		var uncertain bool
		if err := admins[1].QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.storage_writes WHERE job_id=$1 AND state='UNCERTAIN' AND not_before>clock_timestamp())`, job.ID).Scan(&uncertain); err != nil || !uncertain {
			t.Fatal("unknown write discarded its quarantine", uncertain, err)
		}
		if err := queue.Finish(ctx, job, "CANCELLED"); err != nil {
			t.Fatal(err)
		}
	})
	prepare(b)

}

func TestMediaJobsWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_media_jobs")
	_, router := mediaRouter(t, fixture)
	repository, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	queue, err := postgres.NewRoutedJobs(router)
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	job, err := queue.Claim(t.Context(), []string{"UPLOAD_INIT"}, "healthy-media")
	if err != nil || job == nil || job.OwnerID != "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93" {
		t.Fatal(job, err)
	}
	if err := repository.UploadInitialized(t.Context(), *job, "healthy-multipart"); err != nil {
		t.Fatal(err)
	}
	if err := queue.Finish(t.Context(), *job, "SUCCEEDED"); err != nil {
		t.Fatal(err)
	}
	if next, err := queue.Claim(t.Context(), []string{"UPLOAD_INIT"}, "healthy-media"); fault.Code(err) != "dependency_unavailable" || next != nil {
		t.Fatal("incomplete round reported a healthy empty queue", next, err)
	}
	t.Logf("Healthy Media B claimed, initialized and acknowledged a transfer with A physically paused in %s", time.Since(started))
}

func provisionMediaFixture(status identity.AccountStatus, epoch string) identity.ProvisionCommand {
	return identity.ProvisionCommand{WorkflowID: uuid.NewString(), OwnerID: status.ID, Generation: status.Generation, RecoveryEpoch: epoch}
}
