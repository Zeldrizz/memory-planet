//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"memoryplanet/archives/internal/postgres"
	"memoryplanet/archives/internal/workflow"
	"memoryplanet/archives/migrations"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/database"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/testkit"
)

func fixture(t *testing.T) (*postgres.Store, identity.AccountStatus) {
	t.Helper()
	ctx := context.Background()
	cfg := testkit.OwnedDatabase(t, "archives")
	if err := migrations.Apply(ctx, cfg.MigrationDSN); err != nil {
		t.Fatal(err)
	}
	pool, err := database.Open(ctx, cfg.RuntimeDSN, "archives-test", 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return &postgres.Store{
			Pool:  pool,
			Epoch: cfg.RecoveryEpoch,
		}, identity.AccountStatus{
			ID:          uuid.NewString(),
			State:       "ACTIVE",
			Provisioned: true,
			Generation:  1,
			Version:     1,
		}
}

func begin(
	t *testing.T,
	s workflow.Repository,
	status identity.AccountStatus,
) (workflow.Record, workflow.Command) {
	t.Helper()
	hash := sha256.Sum256([]byte("export"))
	c := workflow.Command{OwnerID: status.ID, Key: uuid.NewString(), Hash: hash[:]}
	r, err := s.BeginExport(context.Background(), c, status)
	if err != nil {
		t.Fatal(err)
	}
	return r, c
}
func claim(t *testing.T, s workflow.Repository, owner, id string) workflow.Lease {
	t.Helper()
	j, err := s.Claim(context.Background(), workflow.Reference{OwnerID: owner, ID: id})
	if err != nil || j == nil {
		t.Fatal("missing lease", err)
	}
	return *j
}
func snapshot(t *testing.T, s workflow.Repository, r workflow.Record, count int64) {
	t.Helper()
	j := claim(t, s, r.OwnerID, r.ID)
	in := wire.Snapshot{
		Workflow: r.Workflow,
		At:       time.Now().UTC(),
		Revision: 1,
		Count:    count,
		Library:  json.RawMessage(`{"categories":[],"tags":[],"collections":[]}`),
	}
	if err := s.SnapshotSaved(context.Background(), j, in); err != nil {
		t.Fatal(err)
	}
}
func TestAdmissionConcurrencyCheckpointAndReplay(t *testing.T) {
	ctx := context.Background()
	s, status := fixture(t)
	record, c := begin(t, s, status)
	var wg sync.WaitGroup
	results := make(chan workflow.Record, 4)
	errs := make(chan error, 4)
	for range 4 {
		wg.Go(func() { r, e := s.BeginExport(ctx, c, status); results <- r; errs <- e })
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	for r := range results {
		if r.ID != record.ID {
			t.Fatal("duplicate workflow")
		}
	}
	changed := c
	changed.Hash = make([]byte, 32)
	if _, err := s.BeginExport(ctx, changed, status); fault.Code(err) != "idempotency_conflict" {
		t.Fatal("changed request", err)
	}
	if _, err := s.Status(ctx, status, record.ID); fault.Code(err) != "resource_not_found" {
		t.Fatal("unadmitted status leaked", err)
	}
	snapshot(t, s, record, 2)
	j := claim(t, s, record.OwnerID, record.ID)
	first := wire.SnapshotItem{
		Ordinal:  1,
		MemoryID: uuid.NewString(),
		Item:     json.RawMessage(`{"title":"first"}`),
	}
	page := wire.SnapshotPage{Items: []wire.SnapshotItem{first}, Next: 1}
	if err := s.PageSaved(ctx, j, page, 100); err != nil {
		t.Fatal(err)
	}
	if err := s.PageSaved(ctx, j, page, 100); fault.Code(err) != "state_conflict" {
		t.Fatal("old lease double counted", err)
	}
	j = claim(t, s, record.OwnerID, record.ID)
	if j.Checkpoint != 1 || j.ReservationBytes != 603979876 {
		t.Fatal("checkpoint", j.Checkpoint, j.ReservationBytes)
	}
	second := wire.SnapshotItem{
		Ordinal:  2,
		MemoryID: uuid.NewString(),
		Item:     json.RawMessage(`{"title":"second"}`),
	}
	if err := s.PageSaved(ctx, j, wire.SnapshotPage{Items: []wire.SnapshotItem{second}}, 200); err != nil {
		t.Fatal(err)
	}
	j = claim(t, s, record.OwnerID, record.ID)
	if j.Phase != "RESERVE" {
		t.Fatal("wrong phase", j.Phase)
	}
	receipt := wire.Reservation{Workflow: j.Workflow, Bytes: j.ReservationBytes, State: "ACTIVE"}
	if err := s.Admitted(ctx, j, receipt); err != nil {
		t.Fatal(err)
	}
	public, err := s.Status(ctx, status, record.ID)
	if err != nil || public.State != "PENDING" || public.ID != record.ID || public.ManifestVersion != 1 {
		t.Fatal("public status", public, err)
	}
	repeated, err := s.BeginExport(ctx, c, status)
	if err != nil || !repeated.Admitted {
		t.Fatal("lost 202 reply", repeated, err)
	}
	stranger := status
	stranger.ID = uuid.NewString()
	if _, err = s.Status(ctx, stranger, record.ID); fault.Code(err) != "resource_not_found" {
		t.Fatal("foreign status", err)
	}
}
func TestExpiredWorkflowRevokesLeaseAndCleansOnlyAfterBothReceipts(t *testing.T) {
	ctx := context.Background()
	s, status := fixture(t)
	r, _ := begin(t, s, status)
	snapshot(t, s, r, 1)
	j := claim(t, s, r.OwnerID, r.ID)
	item := wire.SnapshotItem{
		Ordinal:  1,
		MemoryID: uuid.NewString(),
		Item:     json.RawMessage(`{"title":"private"}`),
	}
	if err := s.PageSaved(ctx, j, wire.SnapshotPage{Items: []wire.SnapshotItem{item}}, 100); err != nil {
		t.Fatal(err)
	}
	j = claim(t, s, r.OwnerID, r.ID)
	if _, err := s.Pool.Exec(
		ctx,
		`UPDATE app.workflows SET expires_at=now()-interval '1 second' WHERE id=$1`,
		r.ID,
	); err != nil {
		t.Fatal(err)
	}
	if err := s.Expire(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Admitted(
		ctx,
		j,
		wire.Reservation{Workflow: j.Workflow, Bytes: j.ReservationBytes, State: "ACTIVE"},
	); fault.Code(
		err,
	) != "state_conflict" {
		t.Fatal("late reservation acknowledgement", err)
	}
	cleanup := claim(t, s, r.OwnerID, r.ID)
	if !cleanup.Closed || cleanup.Generation != r.Generation+1 {
		t.Fatal("close fence missing")
	}
	incomplete := wire.CloseReceipt{Workflow: cleanup.Workflow, Closed: true}
	complete := incomplete
	complete.Complete = true
	if err := s.Closed(ctx, cleanup, complete, incomplete); fault.Code(err) != "state_conflict" {
		t.Fatal("unconfirmed logical cleanup", err)
	}
	if err := s.Closed(ctx, cleanup, incomplete, complete); fault.Code(err) != "state_conflict" {
		t.Fatal("unconfirmed physical cleanup", err)
	}
	if err := s.Closed(ctx, cleanup, complete, complete); err != nil {
		t.Fatal(err)
	}
	current, err := s.Workflow(ctx, r.Reference())
	if err != nil || !current.CleanupComplete || current.State != "EXPIRED" || !current.Closed {
		t.Fatal("negative receipt lost", current, err)
	}
	var count int
	var scrubbed bool
	if err = s.Pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.export_items WHERE workflow_id=$1),library IS NULL FROM app.workflows WHERE id=$1`, r.ID).
		Scan(&count, &scrubbed); err != nil ||
		count != 0 ||
		!scrubbed {
		t.Fatal("private metadata retained", count, scrubbed, err)
	}
}
func TestOwnerTombstoneAndBoundedAdmission(t *testing.T) {
	ctx := context.Background()
	s, status := fixture(t)
	r, c := begin(t, s, status)
	begin(t, s, status)
	other := c
	other.Key = uuid.NewString()
	j := claim(t, s, r.OwnerID, r.ID)
	if _, err := s.BeginExport(ctx, other, status); fault.Code(err) != "archive_capacity_exceeded" {
		t.Fatal("unbounded preadmissions", err)
	}
	if _, err := s.Pool.Exec(
		ctx,
		`UPDATE app.owners SET tombstoned=true,generation=2,identity_version=2 WHERE id=$1`,
		status.ID,
	); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BeginExport(ctx, c, status); fault.Code(err) != "state_conflict" {
		t.Fatal("stale status revived deleted owner", err)
	}
	if err := s.SnapshotSaved(
		ctx,
		j,
		wire.Snapshot{Workflow: j.Workflow, At: time.Now(), Revision: 1, Library: json.RawMessage(`{}`)},
	); fault.Code(
		err,
	) != "state_conflict" {
		t.Fatal("late snapshot acknowledgement", err)
	}
}

func TestExpiredExportRetainsHistoryWithoutDownloadCapability(t *testing.T) {
	ctx := context.Background()
	s, owner := fixture(t)
	record, _ := begin(t, s, owner)
	digest := strings.Repeat("a", 64)
	_, err := s.Pool.Exec(ctx, `UPDATE app.workflows SET admitted=true,state='EXPIRED',closed=true,
  phase='DONE',cleanup_complete=true,expires_at=now()-interval '1 day',output=NULL,
  result_bytes=123,result_sha256=$2 WHERE id=$1`, record.ID, digest)
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.Status(ctx, owner, record.ID)
	if err != nil || got.Bytes == nil || *got.Bytes != 123 || got.SHA256 == nil || *got.SHA256 != digest {
		t.Fatal("export history lost", err)
	}
	list, err := s.ExportList(ctx, owner)
	if err != nil || len(list) != 1 || list[0].Bytes == nil || *list[0].Bytes != 123 {
		t.Fatal("list history lost", err)
	}
	if _, _, err = s.Download(ctx, owner, record.ID); err == nil {
		t.Fatal("expired metadata enabled content download")
	}
}

func TestWorkflowProofCannotReadAnotherOwnersResource(t *testing.T) {
	store, status := fixture(t)
	record, _ := begin(t, store, status)
	other := status
	other.ID = uuid.NewString()
	begin(t, store, other)
	proof, err := store.Proof(t.Context(), status.ID, record.ID)
	if err != nil || proof.Workflow != record.Workflow {
		t.Fatal(proof, err)
	}
	if proof, err := store.Proof(t.Context(), other.ID, record.ID); fault.Code(err) != "resource_not_found" || proof.ID != "" {
		t.Fatal("co-located owner read workflow", proof, err)
	}
	if proof, err := store.Proof(t.Context(), "", record.ID); fault.Code(err) != "invalid_request" || proof.ID != "" {
		t.Fatal("ownerless workflow lookup", proof, err)
	}
}
