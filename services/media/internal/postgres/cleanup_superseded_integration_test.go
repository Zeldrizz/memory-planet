//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/google/uuid"

	attachments "memoryplanet/contracts/attachments"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

func TestCleanupSupersededActionPreservesLatestGeneration(t *testing.T) {
	for _, newerComplete := range []bool{false, true} {
		name := "newer_cleanup_pending"
		if newerComplete {
			name = "newer_cleanup_complete"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			store := fixtureStore(t)
			status := owner(t, store)
			in := preparation(store, status, 128)
			if _, err := store.PrepareUpload(ctx, in, status); err != nil {
				t.Fatal(err)
			}
			cancel := attachments.Action{ID: uuid.NewString(), Kind: "CANCEL_UPLOAD", Fence: in.Fence}
			if _, err := store.ApplyAction(ctx, cancel); err != nil {
				t.Fatal(err)
			}
			detach := attachments.Action{ID: uuid.NewString(), Kind: "DETACH", Fence: in.Fence}
			detach.Fence.AssetGeneration++
			if _, err := store.ApplyAction(ctx, detach); err != nil {
				t.Fatal(err)
			}
			var oldJob, newJob *jobs.Job
			for range 2 {
				job, err := store.Claim(ctx, []string{"ATTACHMENT_CLEANUP"}, "cleanup-regression")
				if err != nil || job == nil {
					t.Fatal("claim cleanup", err)
				}
				if job.AggregateID == cancel.ID {
					oldJob = job
				} else if job.AggregateID == detach.ID {
					newJob = job
				}
			}
			if oldJob == nil || newJob == nil {
				t.Fatal("missing cleanup generation")
			}
			if newerComplete {
				plan, err := store.PlanCleanup(ctx, *newJob)
				if err != nil || len(plan.BlobIDs) != 1 {
					t.Fatal("new cleanup plan", err)
				}
				claim, err := store.ClaimBlobDelete(ctx, status.ID, plan.BlobIDs[0])
				if err != nil {
					t.Fatal(err)
				}
				if err = store.ConfirmBlobDeleted(ctx, claim); err != nil {
					t.Fatal(err)
				}
				if err = store.CompleteCleanup(ctx, *newJob); err != nil {
					t.Fatal(err)
				}
			}

			// Losing the lease cannot commit even this non-destructive transition.
			stale := *oldJob
			stale.LeaseToken = uuid.NewString()
			if _, err := store.PlanCleanup(ctx, stale); fault.Code(err) != "state_conflict" {
				t.Fatal("stale lease completed cleanup", err)
			}
			for range 2 {
				plan, err := store.PlanCleanup(ctx, *oldJob)
				if err != nil || plan.State != "OBSOLETE" || len(plan.BlobIDs) != 0 {
					t.Fatal("obsolete cleanup must not delete", plan.State, err)
				}
			}
			receipt, err := store.ActionReceipt(ctx, cancel.Fence.OwnerID, cancel.ID)
			if err != nil || receipt.State != "OBSOLETE" || receipt.ActionHash == "" {
				t.Fatal("terminal receipt", err)
			}
			var generation, receipts, deleted int64
			var state string
			if err = store.Pool.QueryRow(ctx, `SELECT generation,state FROM app.physical_assets WHERE id=$1`, in.Fence.AssetID).
				Scan(&generation, &state); err != nil {
				t.Fatal(err)
			}
			if generation != 3 || (newerComplete && state != "PURGED") || (!newerComplete && state != "PURGING") {
				t.Fatal("older cleanup changed newer asset", generation, state)
			}
			if err = store.Pool.QueryRow(ctx, `SELECT count(*) FROM app.jobs WHERE kind='ACTION_RECEIPT' AND aggregate_id=$1`, cancel.ID).
				Scan(&receipts); err != nil || receipts != 1 {
				t.Fatal("receipt must be queued once", receipts, err)
			}
			if err = store.Pool.QueryRow(ctx, `SELECT count(*) FROM app.blob_objects WHERE asset_id=$1 AND state='DELETED'`, in.Fence.AssetID).
				Scan(&deleted); err != nil {
				t.Fatal(err)
			}
			if newerComplete {
				assertUsage(t, store, status.ID, 0)
				if deleted != 1 {
					t.Fatal("new cleanup did not finish")
				}
			} else {
				assertUsage(t, store, status.ID, 128)
				if deleted != 0 {
					t.Fatal("obsolete cleanup deleted a blob")
				}
			}
		})
	}
}
