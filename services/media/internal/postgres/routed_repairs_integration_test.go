//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	attachments "memoryplanet/contracts/attachments"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func TestRoutedMediaRepairs(t *testing.T) {
	ctx := t.Context()
	sql := testkit.SQLShards(t, "mp_media_repairs")
	catalog, router := mediaRouterWithLimit(t, sql, 4)
	repository, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	repairs, err := postgres.NewRoutedRepairs(router)
	if err != nil {
		t.Fatal(err)
	}
	admins := []*pgx.Conn{}
	stores := []*postgres.Store{}
	for _, node := range sql.Nodes {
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
		admins = append(admins, db)
		t.Cleanup(func() { _ = db.Close(context.Background()) })
		runtime, err := pgx.Connect(ctx, node.RuntimeDSN)
		if err != nil {
			t.Fatal(err)
		}
		stores = append(stores, &postgres.Store{Pool: runtime, Epoch: sql.Epoch})
		t.Cleanup(func() { _ = runtime.Close(context.Background()) })
	}
	nodeFor := func(owner string) int {
		route, _ := catalog.Owner(owner)
		if route.ShardID == "shard-a" {
			return 0
		}
		return 1
	}
	owners := []string{quotaOwnerA, quotaOwnerB, mediaOwner(t, catalog, "shard-b")}
	for _, owner := range owners {
		status := mediaStatus(owner)
		if err := repository.Provision(ctx, provisionMediaFixture(status, sql.Epoch), status); err != nil {
			t.Fatal(err)
		}
	}
	failed := func(owner string) (uploads.Preparation, jobs.Job) {
		t.Helper()
		store := stores[nodeFor(owner)]
		in, job := processingJob(t, store, mediaStatus(owner), "ATTACHMENT")
		if err := store.MediaVerified(ctx, job, "application/octet-stream", map[string]any{}); err != nil {
			t.Fatal(err)
		}
		if err := store.Fail(ctx, job, "dependency_unavailable", true, time.Second); err != nil {
			t.Fatal(err)
		}
		return in, job
	}
	t.Run("failed_codec_attempts_settle_on_their_owners_and_replay_once", func(t *testing.T) {
		items := []struct {
			owner string
			in    uploads.Preparation
			job   jobs.Job
		}{}
		for _, owner := range owners {
			in, job := failed(owner)
			items = append(items, struct {
				owner string
				in    uploads.Preparation
				job   jobs.Job
			}{owner, in, job})
		}
		for range 2 {
			if err := repairs.ReconcileFailedMedia(ctx); err != nil {
				t.Fatal(err)
			}
		}
		for _, item := range items {
			result, err := repository.PhysicalResult(ctx, item.owner, item.in.Fence.AssetID)
			if err != nil || result.State != "FAILED" || result.FailureCode != "processing_interrupted" || !result.Descriptor.OriginalAvailable {
				t.Fatal(result, err)
			}
			var settled bool
			if err := admins[nodeFor(item.owner)].QueryRow(ctx, `SELECT j.repair_completed_at IS NOT NULL AND q.committed_bytes=128 AND q.reserved_bytes=0
    FROM app.jobs j JOIN app.storage_accounts q ON q.owner_id=j.owner_id WHERE j.id=$1`, item.job.ID).Scan(&settled); err != nil || !settled {
				t.Fatal("repair did not settle once", settled, err)
			}
		}
	})
	t.Run("failed_job_repair_rolls_back_asset_quota_and_progress_together", func(t *testing.T) {
		in, job := failed(quotaOwnerA)
		if _, err := admins[0].Exec(ctx, `CREATE FUNCTION app.reject_repair_commit() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN
    IF NEW.repair_completed_at IS NOT NULL THEN RAISE EXCEPTION 'fixture repair unavailable' USING ERRCODE='40001';END IF;RETURN NEW;END;$$;
    CREATE CONSTRAINT TRIGGER reject_repair_commit AFTER UPDATE ON app.jobs DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.reject_repair_commit()`); err != nil {
			t.Fatal(err)
		}
		remove := func() {
			if _, err := admins[0].Exec(context.Background(), `DROP TRIGGER IF EXISTS reject_repair_commit ON app.jobs;DROP FUNCTION IF EXISTS app.reject_repair_commit()`); err != nil {
				t.Error(err)
			}
		}
		defer remove()
		if err := repairs.ReconcileFailedMedia(ctx); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("repair did not report rollback", err)
		}
		var rolledBack bool
		if err := admins[0].QueryRow(ctx, `SELECT j.repair_completed_at IS NULL AND a.state='PROCESSING' AND NOT u.reservation_settled
    FROM app.jobs j JOIN app.physical_assets a ON a.id=j.aggregate_id JOIN app.upload_sessions u ON u.id=a.upload_id WHERE j.id=$1`, job.ID).Scan(&rolledBack); err != nil || !rolledBack {
			t.Fatal("repair left partial effects", rolledBack, err)
		}
		remove()
		if err := repairs.ReconcileFailedMedia(ctx); err != nil {
			t.Fatal(err)
		}
		if result, err := repository.PhysicalResult(ctx, quotaOwnerA, in.Fence.AssetID); err != nil || result.State != "FAILED" {
			t.Fatal(result, err)
		}
	})
	t.Run("real_lost_codec_repair_commit_is_recovered_without_second_effect", func(t *testing.T) {
		in, job := failed(quotaOwnerB)
		proxy := testkit.CutCommitACK(t, sql.Nodes[1].RuntimeDSN, "UPDATE app.jobs SET repair_completed_at")
		changed := sql
		changed.Nodes = append([]testkit.SQLShardNode(nil), sql.Nodes...)
		changed.Nodes[1].RuntimeDSN = proxy.DSN
		_, cutRouter := mediaRouterWithLimit(t, changed, 4)
		candidate, err := postgres.NewRoutedRepairs(cutRouter)
		if err != nil {
			t.Fatal(err)
		}
		proxy.Arm()
		if err := candidate.ReconcileFailedMedia(ctx); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("unknown repair did not report failure", err)
		}
		select {
		case <-proxy.Dropped:
		default:
			t.Fatal("repair COMMIT response was not cut")
		}
		var before, after []byte
		query := `SELECT jsonb_build_object('asset',to_jsonb(a),'job',to_jsonb(j),'quota',to_jsonb(q))
    FROM app.physical_assets a JOIN app.jobs j ON j.id=$2 JOIN app.storage_accounts q ON q.owner_id=a.owner_id WHERE a.id=$1`
		if err := admins[1].QueryRow(ctx, query, in.Fence.AssetID, job.ID).Scan(&before); err != nil {
			t.Fatal(err)
		}
		fresh, err := postgres.NewRoutedRepairs(router)
		if err != nil {
			t.Fatal(err)
		}
		if err := fresh.ReconcileFailedMedia(ctx); err != nil {
			t.Fatal(err)
		}
		if err := admins[1].QueryRow(ctx, query, in.Fence.AssetID, job.ID).Scan(&after); err != nil || !bytes.Equal(before, after) {
			t.Fatal("repair replay changed settled result", err)
		}
	})
	t.Run("real_lost_expiry_commit_keeps_one_permanent_cancellation", func(t *testing.T) {
		status := mediaStatus(quotaOwnerA)
		in := preparation(stores[0], status, 128)
		if _, err := repository.PrepareUpload(ctx, in, status); err != nil {
			t.Fatal(err)
		}
		if _, err := admins[0].Exec(ctx, `UPDATE app.upload_sessions SET expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, in.Fence.UploadID); err != nil {
			t.Fatal(err)
		}
		proxy := testkit.CutCommitACK(t, sql.Nodes[0].RuntimeDSN, "INSERT INTO app.upload_cancellations")
		changed := sql
		changed.Nodes = append([]testkit.SQLShardNode(nil), sql.Nodes...)
		changed.Nodes[0].RuntimeDSN = proxy.DSN
		_, cutRouter := mediaRouterWithLimit(t, changed, 4)
		candidate, err := postgres.NewRoutedRepairs(cutRouter)
		if err != nil {
			t.Fatal(err)
		}
		proxy.Arm()
		if err := candidate.ReconcileUploads(ctx); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("unknown expiry did not report failure", err)
		}
		select {
		case <-proxy.Dropped:
		default:
			t.Fatal("expiry COMMIT response was not cut")
		}
		if err := repairs.ReconcileUploads(ctx); err != nil {
			t.Fatal(err)
		}
		var once bool
		if err := admins[0].QueryRow(ctx, `SELECT count(*)=1 FROM app.upload_cancellations WHERE upload_id=$1`, in.Fence.UploadID).Scan(&once); err != nil || !once {
			t.Fatal("expiry duplicated permanent cancellation", once, err)
		}
	})
	t.Run("late_failed_job_cannot_overwrite_a_published_asset", func(t *testing.T) {
		status := mediaStatus(quotaOwnerA)
		store := stores[0]
		in, job := processingJob(t, store, status, "ATTACHMENT")
		asset, err := store.MediaWork(ctx, job)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.MediaVerified(ctx, job, "application/octet-stream", map[string]any{}); err != nil {
			t.Fatal(err)
		}
		variant := processing.Variant{ID: uuid.NewString(), BlobID: asset.BlobID, Key: asset.Key, Bytes: asset.Bytes, SHA256: asset.SHA256, Mime: "application/octet-stream", Role: "DOWNLOAD"}
		if err := store.PublishMedia(ctx, job, "fixture-v1", []processing.Variant{variant}, map[string]any{}); err != nil {
			t.Fatal(err)
		}
		if err := store.Fail(ctx, job, "dependency_unavailable", true, time.Second); err != nil {
			t.Fatal(err)
		}
		var before, after []byte
		query := `SELECT jsonb_build_object('asset',to_jsonb(a),'quota',to_jsonb(q)) FROM app.physical_assets a JOIN app.storage_accounts q ON q.owner_id=a.owner_id WHERE a.id=$1`
		if err := admins[0].QueryRow(ctx, query, in.Fence.AssetID).Scan(&before); err != nil {
			t.Fatal(err)
		}
		if err := repairs.ReconcileFailedMedia(ctx); err != nil {
			t.Fatal(err)
		}
		if err := admins[0].QueryRow(ctx, query, in.Fence.AssetID).Scan(&after); err != nil || !bytes.Equal(before, after) {
			t.Fatal("late failure changed published data", err)
		}
		var done bool
		if err := admins[0].QueryRow(ctx, `SELECT repair_completed_at IS NOT NULL FROM app.jobs WHERE id=$1`, job.ID).Scan(&done); err != nil || !done {
			t.Fatal("stale job remains a permanent repair lead", done, err)
		}
	})
	// Keep a codec lease on B for the following physical-A-paused phase. It is
	// failed only in that phase, so the normal repair pass must not inspect it.
	paused, pausedJob := processingJob(t, stores[1], mediaStatus(quotaOwnerB), "ATTACHMENT")
	if err := stores[1].MediaVerified(ctx, pausedJob, "application/octet-stream", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	t.Run("old_codec_generation_cannot_fail_a_new_reprocess_attempt", func(t *testing.T) {
		owner := mediaOwner(t, catalog, "shard-a")
		status := mediaStatus(owner)
		store := stores[0]
		if err := repository.Provision(ctx, provisionMediaFixture(status, sql.Epoch), status); err != nil {
			t.Fatal(err)
		}
		in, job := processingJob(t, store, status, "ATTACHMENT")
		if err := store.MediaVerified(ctx, job, "application/octet-stream", nil); err != nil {
			t.Fatal(err)
		}
		if err := store.FailMedia(ctx, job, "dependency_unavailable", true); err != nil {
			t.Fatal(err)
		}
		if err := store.Fail(ctx, job, "dependency_unavailable", true, time.Second); err != nil {
			t.Fatal(err)
		}
		action := attachments.Action{ID: uuid.NewString(), Kind: "REPROCESS", Fence: in.Fence, NextGeneration: 2}
		if _, err := repository.ApplyAction(ctx, action); err != nil {
			t.Fatal(err)
		}
		var before, after []byte
		query := `SELECT jsonb_build_object('asset',to_jsonb(a),'quota',to_jsonb(q)) FROM app.physical_assets a JOIN app.storage_accounts q ON q.owner_id=a.owner_id WHERE a.id=$1`
		if err := admins[0].QueryRow(ctx, query, in.Fence.AssetID).Scan(&before); err != nil {
			t.Fatal(err)
		}
		if err := repairs.ReconcileFailedMedia(ctx); err != nil {
			t.Fatal(err)
		}
		if err := admins[0].QueryRow(ctx, query, in.Fence.AssetID).Scan(&after); err != nil || !bytes.Equal(before, after) {
			t.Fatal("old failed job changed new generation", err)
		}
	})
	t.Run("expired_uploads_keep_their_charge_until_journaled_cancellation", func(t *testing.T) {
		for _, owner := range owners {
			status := mediaStatus(owner)
			in := preparation(stores[nodeFor(owner)], status, 256)
			if _, err := repository.PrepareUpload(ctx, in, status); err != nil {
				t.Fatal(err)
			}
			if _, err := admins[nodeFor(owner)].Exec(ctx, `UPDATE app.upload_sessions SET expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, in.Fence.UploadID); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if err := repairs.ReconcileUploads(ctx); err != nil {
					t.Fatal(err)
				}
			}
			var closed bool
			if err := admins[nodeFor(owner)].QueryRow(ctx, `SELECT u.state='EXPIRED' AND q.reserved_bytes>=256
    AND (SELECT count(*)=1 FROM app.upload_cancellations c WHERE c.upload_id=u.id AND c.owner_id=u.owner_id)
    FROM app.upload_sessions u JOIN app.storage_accounts q ON q.owner_id=u.owner_id WHERE u.id=$1`, in.Fence.UploadID).Scan(&closed); err != nil || !closed {
				t.Fatal("expiry lost charge or duplicated cancellation", closed, err)
			}
		}
	})
	t.Run("unexpired_uploads_and_cancelled_calls_do_not_create_cancellations", func(t *testing.T) {
		status := mediaStatus(quotaOwnerA)
		in := preparation(stores[0], status, 128)
		if _, err := repository.PrepareUpload(ctx, in, status); err != nil {
			t.Fatal(err)
		}
		if err := repairs.ReconcileUploads(ctx); err != nil {
			t.Fatal(err)
		}
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		if err := repairs.ReconcileUploads(cancelled); err == nil {
			t.Fatal("cancelled repair completed")
		}
		var preserved bool
		if err := admins[0].QueryRow(ctx, `SELECT state='INITIALIZING' AND NOT EXISTS(SELECT 1 FROM app.upload_cancellations c WHERE c.upload_id=u.id)
    FROM app.upload_sessions u WHERE u.id=$1`, in.Fence.UploadID).Scan(&preserved); err != nil || !preserved {
			t.Fatal(preserved, err)
		}
	})
	t.Run("retained_foreign_primary_copy_is_not_a_maintenance_lead", func(t *testing.T) {
		status := mediaStatus(quotaOwnerB)
		command := provisionMediaFixture(status, sql.Epoch)
		if err := stores[0].Provision(ctx, command, status); err != nil {
			t.Fatal(err)
		}
		shadow := preparation(stores[0], status, 64)
		if _, err := stores[0].PrepareUpload(ctx, shadow, status); err != nil {
			t.Fatal(err)
		}
		if _, err := admins[0].Exec(ctx, `UPDATE app.upload_sessions SET expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, shadow.Fence.UploadID); err != nil {
			t.Fatal(err)
		}
		if err := repairs.ReconcileUploads(ctx); err != nil {
			t.Fatal(err)
		}
		var untouched bool
		if err := admins[0].QueryRow(ctx, `SELECT state='INITIALIZING' AND NOT EXISTS(SELECT 1 FROM app.upload_cancellations c WHERE c.upload_id=u.id)
    FROM app.upload_sessions u WHERE u.id=$1`, shadow.Fence.UploadID).Scan(&untouched); err != nil || !untouched {
			t.Fatal("retained copy granted maintenance authority", untouched, err)
		}
	})
	next := preparation(stores[1], mediaStatus(quotaOwnerB), 512)
	if _, err := repository.PrepareUpload(ctx, next, mediaStatus(quotaOwnerB)); err != nil {
		t.Fatal(err)
	}
	if _, err := admins[1].Exec(ctx, `CREATE TABLE app.media_repairs_fixture(upload_id uuid,asset_id uuid,job_id uuid)`); err != nil {
		t.Fatal(err)
	}
	if _, err := admins[1].Exec(ctx, `INSERT INTO app.media_repairs_fixture VALUES($1,$2,$3)`, next.Fence.UploadID, paused.Fence.AssetID, pausedJob.ID); err != nil {
		t.Fatal(err)
	}
}

func TestMediaRepairsWithUnavailablePrimary(t *testing.T) {
	ctx := t.Context()
	sql := testkit.SQLShards(t, "mp_media_repairs")
	_, router := mediaRouter(t, sql)
	repairs, err := postgres.NewRoutedRepairs(router)
	if err != nil {
		t.Fatal(err)
	}
	db, err := pgx.Connect(ctx, sql.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	var upload, asset, job string
	if err := db.QueryRow(ctx, `SELECT upload_id::text,asset_id::text,job_id::text FROM app.media_repairs_fixture`).Scan(&upload, &asset, &job); err != nil {
		t.Fatal(err)
	}
	// This is the controlled worker-crash fact. The repair itself uses only the
	// production routing adapter and B's owner/resource/generation rechecks.
	if _, err := db.Exec(ctx, `UPDATE app.jobs SET state='FAILED',lease_token=NULL,lease_until=NULL WHERE id=$1`, job); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `UPDATE app.upload_sessions SET expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, upload); err != nil {
		t.Fatal(err)
	}
	for _, run := range []func(context.Context) error{repairs.ReconcileUploads, repairs.ReconcileFailedMedia} {
		if err := run(ctx); err != nil && fault.Code(err) != "dependency_unavailable" {
			t.Fatal(err)
		}
	}
	var repaired bool
	if err := db.QueryRow(ctx, `SELECT
  EXISTS(SELECT 1 FROM app.upload_sessions WHERE id=$1 AND state='EXPIRED')
  AND EXISTS(SELECT 1 FROM app.physical_assets WHERE id=$2 AND state='FAILED' AND original_available)
  AND EXISTS(SELECT 1 FROM app.jobs WHERE id=$3 AND repair_completed_at IS NOT NULL)`, upload, asset, job).Scan(&repaired); err != nil || !repaired {
		t.Fatal("healthy owner B depended on failed A", repaired, err)
	}
}
