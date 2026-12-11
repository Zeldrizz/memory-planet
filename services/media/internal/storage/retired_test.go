package storage

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/google/uuid"
	"memoryplanet/media/internal/blob"
	"memoryplanet/platform/fault"
)

type retiredRepository struct {
	InventoryRepository
	objects   []RetiredObject
	claims    map[string]DeleteClaim
	confirmed map[string]int
}

func (r *retiredRepository) RetiredCandidates(context.Context) ([]RetiredObject, error) {
	return slices.Clone(r.objects), nil
}
func (r *retiredRepository) ClaimRetired(_ context.Context, o RetiredObject) (*DeleteClaim, error) {
	claim, ok := r.claims[o.BlobID]
	if !ok {
		return nil, nil
	}
	return &claim, nil
}
func (r *retiredRepository) ConfirmBlobDeleted(_ context.Context, c DeleteClaim) error {
	r.confirmed[c.Key]++
	return nil
}

type retiredBlobs struct {
	blob.Store
	pending        map[string][]blob.Multipart
	abortErrorID   string
	deleteErrorKey string
	deleted        map[string]int
	aborted        map[string]int
	lists          int
}

func (b *retiredBlobs) ExactMultiparts(_ context.Context, key string) ([]blob.Multipart, error) {
	b.lists++
	items := b.pending[key]
	return slices.Clone(items[:min(len(items), InventoryMultipartLimit)]), nil
}
func (b *retiredBlobs) Abort(_ context.Context, key, id string) error {
	if id == b.abortErrorID {
		return fault.New("dependency_unavailable")
	}
	b.aborted[id]++
	b.pending[key] = slices.DeleteFunc(b.pending[key], func(m blob.Multipart) bool { return m.ID == id })
	return nil
}
func (b *retiredBlobs) Delete(_ context.Context, key string) error {
	if key == b.deleteErrorKey {
		return fault.New("dependency_unavailable")
	}
	b.deleted[key]++
	return nil
}
func (b *retiredBlobs) Head(context.Context, string) (blob.Info, error) {
	return blob.Info{}, fault.New("resource_not_found")
}

func retiredFixture(count int) (*retiredRepository, *retiredBlobs, Reconciler) {
	r := &retiredRepository{claims: map[string]DeleteClaim{}, confirmed: map[string]int{}}
	b := &retiredBlobs{pending: map[string][]blob.Multipart{}, deleted: map[string]int{}, aborted: map[string]int{}}
	for range count {
		o := RetiredObject{OwnerID: uuid.NewString(), BlobID: uuid.NewString(), Key: "restore/" + uuid.NewString() + "/blobs/" + uuid.NewString()}
		r.objects = append(r.objects, o)
		r.claims[o.BlobID] = DeleteClaim{OwnerID: o.OwnerID, BlobID: o.BlobID, Key: o.Key, Token: uuid.NewString(), Epoch: uuid.NewString()}
	}
	return r, b, Reconciler{Repository: r, Blobs: b, Safety: inventorySafety{}}
}

func TestRetiredRepairBoundsMultipartWorkAndResumesRemainingUploads(t *testing.T) {
	r, b, reconciler := retiredFixture(1)
	o := r.objects[0]
	for i := range 2*InventoryMultipartLimit + 1 {
		b.pending[o.Key] = append(b.pending[o.Key], blob.Multipart{Key: o.Key, ID: fmt.Sprint(i)})
	}
	for pass := range 2 {
		if err := reconciler.Once(t.Context(), "RETIRED"); fault.Code(err) != "dependency_unavailable" {
			t.Fatal("remaining uploads not reported", pass, err)
		}
		if len(b.aborted) != (pass+1)*InventoryMultipartLimit || len(b.deleted) != 0 || len(r.confirmed) != 0 {
			t.Fatal("unbounded pass or premature settlement", len(b.aborted), b.deleted, r.confirmed)
		}
	}
	if err := reconciler.Once(t.Context(), "RETIRED"); err != nil {
		t.Fatal(err)
	}
	if len(b.pending[o.Key]) != 0 || len(b.aborted) != 2*InventoryMultipartLimit+1 || b.deleted[o.Key] != 1 || r.confirmed[o.Key] != 1 {
		t.Fatal("historical key not cleaned", b.pending, b.deleted, r.confirmed)
	}
}

func TestRetiredRepairDoesNotLetOneAbortStarveOtherUploads(t *testing.T) {
	r, b, reconciler := retiredFixture(1)
	key := r.objects[0].Key
	b.pending[key] = []blob.Multipart{{Key: key, ID: "blocked"}, {Key: key, ID: "healthy"}}
	b.abortErrorID = "blocked"
	if err := reconciler.Once(t.Context(), "RETIRED"); fault.Code(err) != "dependency_unavailable" {
		t.Fatal(err)
	}
	if b.aborted["healthy"] != 1 || len(b.pending[key]) != 1 || len(r.confirmed) != 0 {
		t.Fatal("failed first abort starved later work or settled too early")
	}
	b.abortErrorID = ""
	if err := reconciler.Once(t.Context(), "RETIRED"); err != nil || r.confirmed[key] != 1 {
		t.Fatal("retry", err, r.confirmed)
	}
}

func TestRetiredRepairContinuesHealthyOwnerAfterPhysicalFailure(t *testing.T) {
	r, b, reconciler := retiredFixture(2)
	b.deleteErrorKey = r.objects[0].Key
	if err := reconciler.Once(t.Context(), "RETIRED"); fault.Code(err) != "dependency_unavailable" {
		t.Fatal(err)
	}
	if r.confirmed[r.objects[0].Key] != 0 || r.confirmed[r.objects[1].Key] != 1 {
		t.Fatal("one failed key blocked the healthy owner", r.confirmed)
	}
}

func TestRetiredRepairRejectsChangedClaimAndForeignMultipartKey(t *testing.T) {
	for _, field := range []string{"owner", "blob", "key", "multipart"} {
		t.Run(field, func(t *testing.T) {
			r, b, reconciler := retiredFixture(1)
			o := r.objects[0]
			c := r.claims[o.BlobID]
			switch field {
			case "owner":
				c.OwnerID = uuid.NewString()
			case "blob":
				c.BlobID = uuid.NewString()
			case "key":
				c.Key = "other/key"
			case "multipart":
				b.pending[o.Key] = []blob.Multipart{{Key: o.Key + "/neighbor", ID: "foreign"}}
			}
			r.claims[o.BlobID] = c
			if err := reconciler.Once(t.Context(), "RETIRED"); fault.Code(err) != "state_conflict" {
				t.Fatal("changed binding accepted", err)
			}
			if len(b.deleted) != 0 || len(b.aborted) != 0 || len(r.confirmed) != 0 {
				t.Fatal("changed binding authorized I/O")
			}
		})
	}
}

type failedInventorySafety struct{}

func (failedInventorySafety) CheckDeletion(context.Context, DeleteClaim) error {
	return fault.New("dependency_unavailable")
}

func TestRetiredRepairRequiresRetainedCopySafetyBeforeDeletingBytes(t *testing.T) {
	r, b, reconciler := retiredFixture(1)
	reconciler.Safety = failedInventorySafety{}
	if err := reconciler.Once(t.Context(), "RETIRED"); fault.Code(err) != "dependency_unavailable" {
		t.Fatal(err)
	}
	if len(b.deleted) != 0 || len(r.confirmed) != 0 {
		t.Fatal("retained copy failure allowed deletion")
	}
}

func TestRetiredCandidateWithoutConfirmedClaimPerformsNoPhysicalIO(t *testing.T) {
	r, b, reconciler := retiredFixture(1)
	delete(r.claims, r.objects[0].BlobID)
	if err := reconciler.Once(t.Context(), "RETIRED"); err != nil {
		t.Fatal(err)
	}
	if b.lists != 0 || len(b.deleted) != 0 || len(b.aborted) != 0 || len(r.confirmed) != 0 {
		t.Fatal("unconfirmed candidate authorized physical IO")
	}
}
