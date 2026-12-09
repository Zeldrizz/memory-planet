//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"

	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	"memoryplanet/platform/fault"
)

func TestWorkflowReferenceCannotReadOrClaimColocatedOwnersWork(t *testing.T) {
	store, owner := fixture(t)
	ctx := t.Context()
	record, _ := begin(t, store, owner)
	other := owner
	other.ID = uuid.NewString()
	begin(t, store, other)
	foreign := workflow.Reference{OwnerID: other.ID, ID: record.ID}
	value, err := store.Workflow(ctx, foreign)
	if fault.Code(err) != "resource_not_found" || value.ID != "" {
		t.Fatal("co-located owner read the workflow", value, err)
	}
	job, err := store.Claim(ctx, foreign)
	if err != nil || job != nil {
		t.Fatal("co-located owner claimed the workflow", job, err)
	}
	var attempts int
	if err := store.Pool.QueryRow(ctx, `SELECT attempts FROM app.workflows WHERE id=$1`, record.ID).
		Scan(&attempts); err != nil || attempts != 0 {
		t.Fatal("rejected claim changed the workflow", attempts, err)
	}
	if value, err := store.Workflow(ctx, workflow.Reference{ID: record.ID}); fault.Code(err) != "invalid_request" || value.ID != "" {
		t.Fatal("ownerless private read was accepted", value, err)
	}
	if job, err := store.Claim(ctx, workflow.Reference{ID: record.ID}); fault.Code(err) != "invalid_request" || job != nil {
		t.Fatal("ownerless private claim was accepted", job, err)
	}
	job, err = store.Claim(ctx, record.Reference())
	if err != nil || job == nil || job.Reference() != record.Reference() {
		t.Fatal("canonical owner could not claim its workflow", job, err)
	}
	forged := *job
	forged.OwnerID = other.ID
	input := wire.Snapshot{
		Workflow: forged.Workflow, At: time.Now(), Revision: 1,
		Library: json.RawMessage(`{"categories":[],"tags":[],"collections":[]}`),
	}
	if err := store.SnapshotSaved(ctx, forged, input); fault.Code(err) != "state_conflict" {
		t.Fatal("co-located owner reused another owner's lease", err)
	}
	current, err := store.Workflow(ctx, record.Reference())
	if err != nil || current.Phase != "SNAPSHOT" || current.Workflow != record.Workflow {
		t.Fatal("forged acknowledgement changed the canonical workflow", current, err)
	}
}

func TestWorkflowBackgroundClaimSkipsLockedAndRevokedOwners(t *testing.T) {
	store, owner := fixture(t)
	ctx := t.Context()
	record, _ := begin(t, store, owner)
	other, revoked := owner, owner
	other.ID, revoked.ID = uuid.NewString(), uuid.NewString()
	ready, _ := begin(t, store, other)
	cleanup, _ := begin(t, store, revoked)
	if _, err := store.Pool.Exec(ctx, `UPDATE app.owners
        SET tombstoned=true,generation=generation+1 WHERE id=$1`, revoked.ID); err != nil {
		t.Fatal(err)
	}
	lock, err := store.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(context.Background())
	if _, err := lock.Exec(ctx, `SELECT id FROM app.owners WHERE id=$1 FOR UPDATE`, owner.ID); err != nil {
		t.Fatal(err)
	}
	bounded, cancel := context.WithTimeout(ctx, time.Second)
	job, err := store.ClaimNext(bounded)
	cancel()
	if err != nil || job == nil || job.Reference() != ready.Reference() {
		t.Fatal("locked or revoked owner stopped another owner's work", job, err)
	}
	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if job, err := store.Claim(ctx, record.Reference()); err != nil || job == nil {
		t.Fatal("released owner did not resume", job, err)
	}
	if job, err := store.Claim(ctx, cleanup.Reference()); err != nil || job != nil {
		t.Fatal("revoked owner resumed ordinary work", job, err)
	}
	if _, err := store.Pool.Exec(ctx, `UPDATE app.workflows
        SET closed=true,state='CANCELLED',phase='CLEANUP',generation=generation+1
        WHERE owner_id=$1 AND id=$2`, revoked.ID, cleanup.ID); err != nil {
		t.Fatal(err)
	}
	job, err = store.ClaimNext(ctx)
	if err != nil || job == nil || job.Reference() != cleanup.Reference() || job.Phase != "CLEANUP" {
		t.Fatal("tombstone prevented required cleanup", job, err)
	}
	receipt := wire.CloseReceipt{Workflow: job.Workflow, Closed: true, Complete: true}
	if err := store.Closed(ctx, *job, receipt, receipt); err != nil {
		t.Fatal("tombstoned owner cleanup could not complete", err)
	}
}
