package storage

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/google/uuid"
	"memoryplanet/media/internal/blob"
	"memoryplanet/platform/fault"
)

type inventoryFixture struct {
	returnedKey string
	InventoryRepository
	page         InventoryPage
	failKey      string
	storeError   error
	ackError     error
	ackCommitted bool
	confirmed    map[string]int
}

func (f *inventoryFixture) ClaimInventory(context.Context, string) (*InventoryPage, error) {
	f.page.Lease = uuid.NewString()
	out := f.page
	out.Items = slices.Clone(out.Items)
	return &out, nil
}
func (f *inventoryFixture) StoreInventoryPage(_ context.Context, page InventoryPage, items []InventoryItem, next string) error {
	if f.storeError != nil {
		return f.storeError
	}
	f.page = page
	f.page.Items, f.page.Next, f.page.Loaded = slices.Clone(items), next, true
	return nil
}
func (f *inventoryFixture) AdvanceInventoryItem(_ context.Context, page InventoryPage) error {
	if page.Position != f.page.Position {
		return errors.New("item skipped")
	}
	if f.ackError == nil || f.ackCommitted {
		f.page.Position++
	}
	return f.ackError
}
func (f *inventoryFixture) AdvanceInventory(_ context.Context, page InventoryPage, next string) error {
	if f.page.Position != len(f.page.Items) || next != f.page.Next {
		return errors.New("incomplete page")
	}
	f.page = InventoryPage{Kind: page.Kind, Epoch: page.Epoch, Cursor: next}
	return nil
}
func (f *inventoryFixture) RetiredKey(_ context.Context, key string) (*DeleteClaim, error) {
	if key == f.failKey {
		return nil, fault.New("dependency_unavailable")
	}
	if key == "unknown/key" {
		return nil, nil
	}
	if f.returnedKey != "" {
		return &DeleteClaim{Key: f.returnedKey}, nil
	}
	return &DeleteClaim{Key: key}, nil
}
func (f *inventoryFixture) ConfirmBlobDeleted(_ context.Context, claim DeleteClaim) error {
	f.confirmed[claim.Key]++
	return nil
}

type inventoryBlobs struct {
	blob.Store
	listings int
	effects  map[string]int
}

func (f *inventoryBlobs) Objects(context.Context, string) (blob.ObjectPage, error) {
	f.listings++
	return blob.ObjectPage{Items: []blob.ListedObject{{Key: "known/first"}, {Key: "known/second"}, {Key: "unknown/key"}}, Next: "opaque-next"}, nil
}
func (f *inventoryBlobs) MultipartPage(context.Context, string) (blob.MultipartPage, error) {
	f.listings++
	return blob.MultipartPage{Items: []blob.Multipart{{Key: "known/first", ID: "part-one"}, {Key: "known/second", ID: "part-two"}, {Key: "unknown/key", ID: "unknown-part"}}, Next: "opaque-next"}, nil
}
func (f *inventoryBlobs) Delete(_ context.Context, key string) error { f.effects[key]++; return nil }
func (f *inventoryBlobs) Head(context.Context, string) (blob.Info, error) {
	return blob.Info{}, fault.New("resource_not_found")
}
func (f *inventoryBlobs) Abort(_ context.Context, key, id string) error {
	if (key == "known/first" && id != "part-one") || (key == "known/second" && id != "part-two") {
		return errors.New("multipart identity changed")
	}
	f.effects[key]++
	return nil
}

type inventorySafety struct{}

func (inventorySafety) CheckDeletion(context.Context, DeleteClaim) error { return nil }

func newInventoryFixture(kind string) (*inventoryFixture, *inventoryBlobs, Reconciler) {
	repo := &inventoryFixture{page: InventoryPage{Kind: kind, Epoch: uuid.NewString()}, confirmed: map[string]int{}}
	blobs := &inventoryBlobs{effects: map[string]int{}}
	return repo, blobs, Reconciler{Repository: repo, Blobs: blobs, Safety: inventorySafety{}}
}

func TestInventoryResumesPersistedPageAfterInterruptedItem(t *testing.T) {
	for _, kind := range []string{"OBJECTS", "MULTIPARTS"} {
		t.Run(kind, func(t *testing.T) {
			repo, blobs, reconciler := newInventoryFixture(kind)
			repo.failKey = "known/second"
			if err := reconciler.Once(t.Context(), kind); fault.Code(err) != "dependency_unavailable" {
				t.Fatal("interrupted item", err)
			}
			if repo.page.Cursor != "" || !repo.page.Loaded || repo.page.Position != 1 || blobs.effects["known/first"] != 1 {
				t.Fatal("progress lost or page cursor advanced before completion", repo.page, blobs.effects)
			}
			repo.failKey = ""
			// A replacement worker reads the saved page; it must not relist a
			// possibly changed S3 prefix or repeat the completed first item.
			if err := reconciler.Once(t.Context(), kind); err != nil {
				t.Fatal(err)
			}
			if blobs.listings != 1 || blobs.effects["known/first"] != 1 || blobs.effects["known/second"] != 1 || blobs.effects["unknown/key"] != 0 || repo.page.Cursor != "opaque-next" || repo.page.Loaded {
				t.Fatal("resume changed immutable listing or touched an unknown key", repo.page, blobs.effects, blobs.listings)
			}
		})
	}
}

func TestInventoryDoesNotActBeforeManifestCommit(t *testing.T) {
	repo, blobs, reconciler := newInventoryFixture("OBJECTS")
	repo.storeError = fault.New("dependency_unavailable")
	if err := reconciler.Once(t.Context(), "OBJECTS"); fault.Code(err) != "dependency_unavailable" {
		t.Fatal(err)
	}
	if len(blobs.effects) != 0 || len(repo.confirmed) != 0 || repo.page.Loaded {
		t.Fatal("unconfirmed manifest authorized effects")
	}
}

func TestInventoryRecoversUncertainItemAcknowledgement(t *testing.T) {
	for _, committed := range []bool{false, true} {
		t.Run(map[bool]string{false: "rolled_back", true: "committed_response_lost"}[committed], func(t *testing.T) {
			repo, blobs, reconciler := newInventoryFixture("OBJECTS")
			repo.ackError, repo.ackCommitted = fault.New("dependency_unavailable"), committed
			if err := reconciler.Once(t.Context(), "OBJECTS"); fault.Code(err) != "dependency_unavailable" {
				t.Fatal(err)
			}
			if repo.page.Cursor != "" {
				t.Fatal("uncertain item completed page")
			}
			repo.ackError = nil
			if err := reconciler.Once(t.Context(), "OBJECTS"); err != nil {
				t.Fatal(err)
			}
			wantFirst := 2
			if committed {
				wantFirst = 1
			}
			if blobs.effects["known/first"] != wantFirst || blobs.effects["known/second"] != 1 || blobs.listings != 1 || repo.page.Cursor != "opaque-next" {
				t.Fatal("incorrect durable position after uncertain acknowledgement", repo.page, blobs.effects)
			}
		})
	}
}

func TestInventoryRejectsClaimForDifferentPhysicalKey(t *testing.T) {
	for _, kind := range []string{"OBJECTS", "MULTIPARTS"} {
		t.Run(kind, func(t *testing.T) {
			repo, blobs, reconciler := newInventoryFixture(kind)
			repo.returnedKey = "other/rebound-key"
			if err := reconciler.Once(t.Context(), kind); fault.Code(err) != "state_conflict" {
				t.Fatal("mismatched physical claim accepted", err)
			}
			if len(blobs.effects) != 0 || repo.page.Position != 0 || len(repo.confirmed) != 0 {
				t.Fatal("mismatched claim authorized physical I/O or progress", repo.page, blobs.effects)
			}
		})
	}
}
