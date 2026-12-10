//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"testing"

	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/memories/internal/uploads"
	"memoryplanet/platform/fault"
)

type mediaPreparation func(context.Context, wire.Preparation) (wire.Prepared, error)

func (f mediaPreparation) Prepare(ctx context.Context, in wire.Preparation) (wire.Prepared, error) {
	return f(ctx, in)
}

func TestUploadSagaRetriesUnknownOutcomeAndFencesLateBinding(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, store, dir)
	memoryID := emptyMemory(t, store, dir, owner)
	cmd := command(owner, "POST /api/v1/memories/"+memoryID+"/uploads")
	var uploadID string
	for range 2 {
		if err := scoped(t, store, dir, owner, func(request *postgres.Store) error {
			out, err := request.StartUpload(
				ctx,
				cmd,
				memoryID,
				wire.Input{Filename: "moment.png", MIME: "image/png", Bytes: 123, SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
				1<<30,
			)
			if uploadID != "" && uploadID != out.ID {
				t.Fatal("request retry duplicated saga")
			}
			uploadID = out.ID
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	var received wire.Preparation
	calls := 0
	coordinator := uploads.Coordinator{
		Repository: store,
		Media: mediaPreparation(func(_ context.Context, in wire.Preparation) (wire.Prepared, error) {
			calls++
			if calls == 1 {
				received = in
				return wire.Prepared{}, errors.New("response lost after durable media reservation")
			}
			if in.Fence != received.Fence {
				t.Fatal("retry changed reservation identity")
			}
			return wire.Prepared{Fence: in.Fence, RequestHash: in.RequestHash}, nil
		}),
	}
	if err := coordinator.Once(ctx, uploadID); err == nil {
		t.Fatal("unknown outcome swallowed")
	}
	pending, err := store.UploadPreparation(ctx, uploadID)
	if err != nil || pending.State != "PENDING" {
		t.Fatal("unknown outcome cancelled slot", err)
	}
	if err = scoped(t, store, dir, owner, func(request *postgres.Store) error {
		_, err := request.TransitionMemory(
			ctx,
			command(owner, "POST /api/v1/memories/"+memoryID+"/trash"),
			memoryID,
			1,
			"trash",
			keyring(),
		)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err = coordinator.Once(ctx, uploadID); err != nil {
		t.Fatal(err)
	}
	ended, err := store.UploadPreparation(ctx, uploadID)
	if err != nil || ended.State != "CANCELLED" {
		t.Fatal("late bind accepted", err)
	}
	var oldCancellation bool
	if err = store.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.attachment_actions WHERE asset_id=$1 AND kind='CANCEL_UPLOAD'
  AND (fence->>'asset_generation')::bigint=$2 AND (fence->>'memory_generation')::bigint=$3)`,
		received.Fence.AssetID, received.Fence.AssetGeneration, received.Fence.MemoryGeneration).
		Scan(&oldCancellation); err != nil ||
		!oldCancellation {
		t.Fatal("cancellation did not retain old generation", err)
	}
	if err = coordinator.Once(ctx, uploadID); err != nil || calls != 2 {
		t.Fatal("terminal saga called media again", err)
	}
}
func TestQuotaRefusalReleasesInvisibleSlot(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, store, dir)
	id := emptyMemory(t, store, dir, owner)
	var uploadID string
	if err := scoped(t, store, dir, owner, func(request *postgres.Store) error {
		out, err := request.StartUpload(
			ctx,
			command(owner, "POST /api/v1/memories/"+id+"/uploads"),
			id,
			wire.Input{Filename: "small.jpg", Bytes: 100, SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
			1<<30,
		)
		uploadID = out.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	coordinator := uploads.Coordinator{
		Repository: store,
		Media: mediaPreparation(func(context.Context, wire.Preparation) (wire.Prepared, error) {
			return wire.Prepared{}, fault.New("quota_exceeded")
		}),
	}
	if err := coordinator.Once(ctx, uploadID); err != nil {
		t.Fatal(err)
	}
	out, err := store.UploadPreparation(ctx, uploadID)
	if err != nil || out.State != "REJECTED" || out.ErrorCode != "quota_exceeded" {
		t.Fatal("quota refusal not persisted", err)
	}
	var remaining int
	if err = store.Pool.QueryRow(ctx, `SELECT count(*) FROM app.attachment_slots WHERE memory_id=$1 AND NOT terminal`, id).
		Scan(&remaining); err != nil ||
		remaining != 0 {
		t.Fatal("failed preparation consumed attachment limit", err)
	}
}

func TestDefinitiveRefusalAfterUnknownOutcomeStillCompensates(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, store, dir)
	memoryID := emptyMemory(t, store, dir, owner)
	var id string
	if err := scoped(t, store, dir, owner, func(request *postgres.Store) error {
		out, err := request.StartUpload(
			ctx,
			command(owner, "POST /api/v1/memories/"+memoryID+"/uploads"),
			memoryID,
			wire.Input{Filename: "file.bin", MIME: "application/octet-stream", Bytes: 128, SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
			1<<30,
		)
		id = out.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	work, err := store.UploadPreparation(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = store.RejectUpload(ctx, work.Preparation, "state_conflict"); err != nil {
			t.Fatal(err)
		}
	}
	var count int
	if err = store.Pool.QueryRow(ctx, `SELECT count(*) FROM app.attachment_actions WHERE asset_id=$1
        AND kind='CANCEL_UPLOAD' AND (fence->>'asset_generation')::bigint=$2`, work.Preparation.Fence.AssetID,
		work.Preparation.Fence.AssetGeneration).Scan(&count); err != nil || count != 1 {
		t.Fatal("unknown committed reservation left uncompensated", count, err)
	}
}

func TestMissingInitialDigestCreatesNoUploadSaga(t *testing.T) {
	ctx := t.Context()
	store := fixtureStore(t)
	directory := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, store, directory)
	memoryID := emptyMemory(t, store, directory, owner)
	err := scoped(t, store, directory, owner, func(request *postgres.Store) error {
		_, err := request.StartUpload(ctx, command(owner, "POST /api/v1/memories/"+memoryID+"/uploads"), memoryID,
			wire.Input{Filename: "photo.jpg", Bytes: 128, MIME: "image/jpeg"}, 0)
		return err
	})
	if fault.Code(err) != "invalid_request" {
		t.Fatal("hashless admission", err)
	}
	var sagas, slots, jobs int
	if err := store.Pool.QueryRow(ctx, `SELECT
  (SELECT count(*) FROM app.upload_sagas WHERE owner_id=$1),
  (SELECT count(*) FROM app.attachment_slots WHERE memory_id=$2),
  (SELECT count(*) FROM app.jobs WHERE owner_id=$1 AND kind='UPLOAD_SAGA')`, owner, memoryID).
		Scan(&sagas, &slots, &jobs); err != nil || sagas != 0 || slots != 0 || jobs != 0 {
		t.Fatal("invalid admission left durable effects", sagas, slots, jobs, err)
	}
}
