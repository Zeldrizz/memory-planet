//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/archives"
	attachments "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/platform/fault"
)

func archiveRequest(s *postgres.Store, status identity.AccountStatus, bytes int64) wire.ReservationRequest {
	return wire.ReservationRequest{
		Workflow: wire.Workflow{ID: uuid.NewString(), OwnerID: status.ID, Kind: "EXPORT",
			Generation: 1, OwnerGeneration: status.Generation, RecoveryEpoch: s.Epoch},
		Bytes: bytes,
	}
}
func TestArchiveReservationsConcurrencyAndPermanentClose(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	status := owner(t, s)
	request := archiveRequest(s, status, 1024)
	var wg sync.WaitGroup
	results := make(chan error, 4)
	for range 4 {
		wg.Go(func() { _, err := s.ReserveArchive(ctx, request, status); results <- err })
	}
	wg.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
	usage, err := s.UsageSnapshot(ctx, status)
	if err != nil || usage.Usage.TemporaryArchiveBytes != 1024 || usage.Usage.ReservedBytes != 0 ||
		usage.Usage.CommittedBytes != 0 {
		t.Fatal("temporary storage changed normal quota", usage, err)
	}
	changed := request
	changed.Bytes++
	if _, err = s.ReserveArchive(ctx, changed, status); fault.Code(err) != "idempotency_conflict" {
		t.Fatal("changed reservation", err)
	}
	second := archiveRequest(s, status, 2048)
	if _, err = s.ReserveArchive(ctx, second, status); err != nil {
		t.Fatal(err)
	}
	third := archiveRequest(s, status, 512)
	if _, err = s.ReserveArchive(ctx, third, status); fault.Code(err) != "archive_capacity_exceeded" {
		t.Fatal("active operation budget", err)
	}
	retained, err := s.RetainArchive(ctx, request.Workflow, status)
	if err != nil || !retained.Complete || retained.Closed {
		t.Fatal("retain", retained, err)
	}
	if _, err = s.ReserveArchive(ctx, third, status); err != nil {
		t.Fatal("retained result consumed active slot", err)
	}
	if _, err = s.ReserveArchive(ctx, request, status); fault.Code(err) != "state_conflict" {
		t.Fatal("retained restarted", err)
	}
	closing := request.Workflow
	closing.Generation++
	for range 2 {
		receipt, err := s.CloseArchive(ctx, closing, status)
		if err != nil || !receipt.Complete || !receipt.Closed {
			t.Fatal("close", receipt, err)
		}
	}
	if _, err = s.ReserveArchive(ctx, request, status); fault.Code(err) != "state_conflict" {
		t.Fatal("late reserve", err)
	}
	request.Generation = 99
	if _, err = s.ReserveArchive(ctx, request, status); fault.Code(err) != "state_conflict" {
		t.Fatal("larger generation resurrected", err)
	}
	before := archiveRequest(s, status, 1024)
	if _, err = s.CloseArchive(ctx, before.Workflow, status); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ReserveArchive(ctx, before, status); fault.Code(err) != "state_conflict" {
		t.Fatal("close before reserve", err)
	}
	after, err := s.UsageSnapshot(ctx, status)
	if err != nil || after.Usage.TemporaryArchiveBytes != 2560 || after.Revision <= usage.Revision {
		t.Fatal("reservation release snapshot", after, err)
	}
}

func TestArchiveReservationCapacityAndIdentityFences(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	status := owner(t, s)
	if _, err := s.Pool.Exec(
		ctx,
		`UPDATE app.archive_capacity SET owner_temporary_bytes=100, deployment_temporary_bytes=150`,
	); err != nil {
		t.Fatal(err)
	}
	a := archiveRequest(s, status, 90)
	if _, err := s.ReserveArchive(ctx, a, status); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReserveArchive(
		ctx,
		archiveRequest(s, status, 11),
		status,
	); fault.Code(
		err,
	) != "archive_capacity_exceeded" {
		t.Fatal("owner budget", err)
	}
	other := owner(t, s)
	if _, err := s.ReserveArchive(
		ctx,
		archiveRequest(s, other, 61),
		other,
	); fault.Code(
		err,
	) != "archive_capacity_exceeded" {
		t.Fatal("deployment budget", err)
	}
	stale := status
	if _, err := s.Pool.Exec(
		ctx,
		`UPDATE app.storage_accounts SET tombstoned=true,generation=2,identity_version=2 WHERE owner_id=$1`,
		status.ID,
	); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReserveArchive(ctx, a, stale); fault.Code(err) != "state_conflict" {
		t.Fatal("stale identity revived owner", err)
	}
	status.Generation = 2
	status.Version = 2
	status.State = "DELETING"
	receipt, err := s.CloseArchive(ctx, a.Workflow, status)
	if err != nil || !receipt.Complete {
		t.Fatal("deleted owner cleanup", receipt, err)
	}
}

func TestArchivePinsSerializeWithCleanupAndClose(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	status := owner(t, s)
	request := archiveRequest(s, status, 1024)
	if _, err := s.ReserveArchive(ctx, request, status); err != nil {
		t.Fatal(err)
	}
	in := preparation(s, status, 128)
	if _, err := s.PrepareUpload(ctx, in, status); err != nil {
		t.Fatal(err)
	}
	var blobID string
	if err := s.Pool.QueryRow(ctx, `UPDATE app.blob_objects SET state='AVAILABLE',actual_bytes=128,sha256=$2,mime='application/octet-stream'
        WHERE owner_id=$1 RETURNING id::text`, status.ID, strings.Repeat("a", 64)).
		Scan(&blobID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pool.Exec(
		ctx,
		`UPDATE app.physical_assets SET original_available=true,state='READY' WHERE id=$1`,
		in.Fence.AssetID,
	); err != nil {
		t.Fatal(err)
	}
	q := wire.SourceRequest{Workflow: request.Workflow, Slot: wire.Slot{Fence: in.Fence}}
	source, err := s.ResolveArchiveSource(ctx, q, status)
	if err != nil || source.PinID == "" || source.SHA256 != strings.Repeat("a", 64) {
		t.Fatal("source", source, err)
	}
	again, err := s.ResolveArchiveSource(ctx, q, status)
	if err != nil || again != source {
		t.Fatal("source repeat", again, err)
	}
	read := wire.SourceQuery{Workflow: request.Workflow, PinID: source.PinID}
	if content, err := s.ArchiveSourceContent(
		ctx,
		read,
		status,
	); err != nil ||
		content.Physical.Bytes != 128 {
		t.Fatal("source content", content, err)
	}
	action := attachments.Action{ID: uuid.NewString(), Kind: "DETACH", Fence: in.Fence}
	if _, err = s.ApplyAction(ctx, action); err != nil {
		t.Fatal(err)
	}
	// Simulate the durable retirement produced by attachment cleanup; the
	// test pauses before external DELETE to exercise the shared pin fence.
	if _, err = s.Pool.Exec(
		ctx,
		`UPDATE app.blob_objects SET state='RETIRED',retirement_id=$2 WHERE id=$1`,
		blobID,
		action.ID,
	); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ClaimBlobDelete(ctx, status.ID, blobID); fault.Code(err) != "state_conflict" {
		t.Fatal("GC ignored source pin", err)
	}
	closeWorkflow := request.Workflow
	closeWorkflow.Generation++
	receipt, err := s.CloseArchive(ctx, closeWorkflow, status)
	if err != nil || !receipt.Complete {
		t.Fatal("close pins", receipt, err)
	}
	if _, err = s.ResolveArchiveSource(ctx, q, status); fault.Code(err) != "state_conflict" {
		t.Fatal("late resolve", err)
	}
	if _, err = s.ArchiveSourceContent(ctx, read, status); fault.Code(err) != "state_conflict" {
		t.Fatal("late read", err)
	}
	if _, err = s.ClaimBlobDelete(ctx, status.ID, blobID); err != nil {
		t.Fatal("GC after source release", err)
	}
}

func TestArchiveCloseKeepsCapacityUntilPhysicalDeletion(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	status := owner(t, s)
	request := archiveRequest(s, status, 1024)
	if _, err := s.ReserveArchive(ctx, request, status); err != nil {
		t.Fatal(err)
	}
	blobID := uuid.NewString()
	if _, err := s.Pool.Exec(
		ctx,
		`INSERT INTO app.blob_objects(id,owner_id,purpose,object_key,expected_bytes,recovery_epoch,archive_workflow_id)
        VALUES($1,$2,'EXPORT',$3,1024,$4,$5)`,
		blobID,
		status.ID,
		"exports/"+blobID,
		s.Epoch,
		request.ID,
	); err != nil {
		t.Fatal(err)
	}
	receipt, err := s.CloseArchive(ctx, request.Workflow, status)
	if err != nil || receipt.Complete || !receipt.Closed {
		t.Fatal("released unconfirmed output", receipt, err)
	}
	usage, err := s.UsageSnapshot(ctx, status)
	if err != nil || usage.Usage.TemporaryArchiveBytes != 1024 {
		t.Fatal("released bytes too early", usage, err)
	}
	claim, err := s.ClaimBlobDelete(ctx, status.ID, blobID)
	if err != nil {
		t.Fatal("closed archive did not authorize cleanup", err)
	}
	if _, err = s.ReserveArchive(ctx, request, status); fault.Code(err) != "state_conflict" {
		t.Fatal("reserve during DELETE", err)
	}
	if err = s.ConfirmBlobDeleted(ctx, claim); err != nil {
		t.Fatal(err)
	}
	receipt, err = s.CloseArchive(ctx, request.Workflow, status)
	if err != nil || !receipt.Complete {
		t.Fatal("physical receipt ignored", receipt, err)
	}
	usage, err = s.UsageSnapshot(ctx, status)
	if err != nil || usage.Usage.TemporaryArchiveBytes != 0 {
		t.Fatal("capacity not released", usage, err)
	}
}
