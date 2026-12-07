//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/securetoken"
)

func keyring() securetoken.Keyring {
	return securetoken.Keyring{
		Current: "test",
		Keys:    map[string][]byte{"test": make([]byte, 32)},
	}
}
func emptyMemory(t *testing.T, store *postgres.Store, dir directory, owner string) string {
	t.Helper()
	var id string
	if err := scoped(t, store, dir, owner, func(request *postgres.Store) error {
		out, err := request.CreateMemory(
			context.Background(),
			command(owner, "POST /api/v1/memories"),
			memory.Input{Location: &memory.Location{Lon: 37.6, Lat: 55.7, Source: "MANUAL"}},
		)
		id = out.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return id
}
func reservation(t *testing.T, store *postgres.Store, dir directory, owner, memoryID string) wire.Receipt {
	t.Helper()
	hash := sha256.Sum256([]byte("attachment fixture"))
	in := wire.Reservation{
		AssetID:       uuid.NewString(),
		UploadID:      uuid.NewString(),
		OwnerID:       owner,
		MemoryID:      memoryID,
		Kind:          "IMAGE",
		DisplayName:   "fixture.png",
		RecoveryEpoch: store.Epoch,
		RequestHash:   hash[:],
	}
	var receipt wire.Receipt
	for range 2 {
		if err := scoped(t, store, dir, owner, func(request *postgres.Store) error {
			var err error
			receipt, err = request.ReserveAttachment(context.Background(), in)
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	return receipt
}
func readyResult(f wire.Fence) wire.Result {
	return wire.Result{
		Fence:    f,
		Revision: 1,
		State:    "READY",
		Descriptor: wire.Descriptor{
			ManifestID:        uuid.NewString(),
			SourceQuality:     "ORIGINAL",
			OriginalAvailable: true,
			Variants: []wire.Variant{
				{
					ID:                uuid.NewString(),
					BlobID:            uuid.NewString(),
					SHA256:            strings.Repeat("a", 64),
					Role:              "DISPLAY",
					MIME:              "image/webp",
					Bytes:             128,
					MetadataSanitized: true,
				},
			},
		},
	}
}
func bind(t *testing.T, store *postgres.Store, dir directory, receipt wire.Receipt) {
	t.Helper()
	if err := scoped(t, store, dir, receipt.Fence.OwnerID, func(request *postgres.Store) error {
		_, err := request.BindAttachment(context.Background(), receipt.Fence)
		return err
	}); err != nil {
		t.Fatal(err)
	}
}
func TestAttachmentBindingRevisionAndLifecycleFences(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, store, dir)
	id := emptyMemory(t, store, dir, owner)
	receipt := reservation(t, store, dir, owner, id)
	// Hidden reservations never appear in the old public DTO or count as content.
	if err := scoped(t, store, dir, owner, func(request *postgres.Store) error {
		record, err := request.Memory(ctx, owner, id)
		if err != nil {
			return err
		}
		if len(record.Media) != 0 {
			t.Fatal("reservation exposed")
		}
		_, err = request.TransitionMemory(
			ctx,
			command(owner, "POST /api/v1/memories/"+id+"/publish"),
			id,
			1,
			"publish",
			keyring(),
		)
		if fault.Code(err) != "empty_published_memory" {
			t.Fatal("reservation counted as content", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	bind(t, store, dir, receipt)
	// A physically verified original can be authorized before the READY callback.
	if err := scoped(t, store, dir, owner, func(request *postgres.Store) error {
		_, err := request.AuthorizeMedia(ctx, owner, receipt.Fence.AssetID, "")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	result := readyResult(receipt.Fence)
	first, err := store.ApplyAttachment(ctx, result, dir.statuses[owner])
	if err != nil {
		t.Fatal(err)
	}
	second, err := store.ApplyAttachment(ctx, result, dir.statuses[owner])
	if err != nil || second.Version != first.Version {
		t.Fatal("duplicate result changed public version", err)
	}
	conflict := result
	conflict.State = "FAILED"
	if _, err = store.ApplyAttachment(
		ctx,
		conflict,
		dir.statuses[owner],
	); fault.Code(
		err,
	) != "state_conflict" {
		t.Fatal("conflicting same revision accepted", err)
	}
	caption := "User caption"
	if err = scoped(t, store, dir, owner, func(request *postgres.Store) error {
		_, err := request.UpdateMedia(
			ctx,
			command(owner, "PATCH /api/v1/media/"+receipt.Fence.AssetID),
			receipt.Fence.AssetID,
			first.Version,
			&caption,
			nil,
		)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if _, err = store.ApplyAttachment(ctx, result, dir.statuses[owner]); err != nil {
		t.Fatal(err)
	}
	if err = scoped(t, store, dir, owner, func(request *postgres.Store) error {
		record, err := request.Memory(ctx, owner, id)
		if err != nil {
			return err
		}
		raw, _ := json.Marshal(record.Media)
		if !strings.Contains(string(raw), caption) || strings.Contains(string(raw), "blob_id") ||
			strings.Contains(string(raw), "sha256") {
			t.Fatal("public projection leaked storage metadata or lost caption")
		}
		_, err = request.TransitionMemory(
			ctx,
			command(owner, "POST /api/v1/memories/"+id+"/trash"),
			id,
			1,
			"trash",
			keyring(),
		)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	late, err := store.ApplyAttachment(ctx, result, dir.statuses[owner])
	if err != nil || !late.Terminal {
		t.Fatal("late completion crossed trash fence", err)
	}
	if err = scoped(t, store, dir, owner, func(request *postgres.Store) error {
		_, err := request.TransitionMemory(
			ctx,
			command(owner, "POST /api/v1/memories/"+id+"/restore"),
			id,
			2,
			"restore",
			keyring(),
		)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err = scoped(t, store, dir, owner, func(request *postgres.Store) error {
		permission, err := request.AuthorizeMedia(
			ctx,
			owner,
			receipt.Fence.AssetID,
			result.Descriptor.Variants[0].ID,
		)
		if err == nil && permission.Fence.MemoryGeneration != 3 {
			t.Fatal("restore did not explicitly rebind retained manifest")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	missing := result
	missing.Fence.AssetID = uuid.NewString()
	if _, err = store.ApplyAttachment(
		ctx,
		missing,
		dir.statuses[owner],
	); fault.Code(
		err,
	) != "resource_not_found" {
		t.Fatal("callback created missing attachment", err)
	}
}

func TestPublishAndDetachAreSerialized(t *testing.T) {
	store := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, store, dir)
	id := emptyMemory(t, store, dir, owner)
	receipt := reservation(t, store, dir, owner, id)
	bind(t, store, dir, receipt)
	result, err := store.ApplyAttachment(
		context.Background(),
		readyResult(receipt.Fence),
		dir.statuses[owner],
	)
	if err != nil {
		t.Fatal(err)
	}
	outcomes := make(chan error, 2)
	start := make(chan struct{})
	var group sync.WaitGroup
	for _, publish := range []bool{true, false} {
		group.Go(func() {
			<-start
			outcomes <- scoped(t, store, dir, owner, func(request *postgres.Store) error {
				if publish {
					_, err := request.TransitionMemory(context.Background(), command(owner, "POST /api/v1/memories/"+id+"/publish"), id, 1, "publish", keyring())
					return err
				}
				_, err := request.DeleteMedia(context.Background(), command(owner, "DELETE /api/v1/media/"+receipt.Fence.AssetID), receipt.Fence.AssetID, result.Version, keyring())
				return err
			})
		})
	}
	close(start)
	group.Wait()
	close(outcomes)
	successes, denied := 0, 0
	for err := range outcomes {
		if err == nil {
			successes++
		} else if fault.Code(err) == "empty_published_memory" {
			denied++
		} else {
			t.Fatal(err)
		}
	}
	if successes != 1 || denied != 1 {
		t.Fatal("publish/detach race broke invariant", successes, denied)
	}
}
