package storage

import (
	"context"
	"errors"
	"time"

	"memoryplanet/media/internal/blob"
	"memoryplanet/platform/fault"
)

type InventoryPages interface {
	ClaimInventory(context.Context, string) (*InventoryPage, error)
	StoreInventoryPage(context.Context, InventoryPage, []InventoryItem, string) error
	AdvanceInventoryItem(context.Context, InventoryPage) error
	AdvanceInventory(context.Context, InventoryPage, string) error
}

type InventoryRepository interface {
	InventoryPages
	RetiredCandidates(context.Context) ([]RetiredObject, error)
	ClaimRetired(context.Context, RetiredObject) (*DeleteClaim, error)
	RetiredKey(context.Context, string) (*DeleteClaim, error)
	ConfirmBlobDeleted(context.Context, DeleteClaim) error
}
type Reconciler struct {
	Safety     DeletionSafety
	Repository InventoryRepository
	Blobs      blob.Store
}

// Permanent negative storage records also repair writes which completed after
// a remote timeout. Unknown keys are never deleted by an inventory heuristic.
func (r Reconciler) Once(ctx context.Context, kind string) error {
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	if kind == "RETIRED" {
		return r.reconcileRetired(ctx)
	}
	claim, err := r.Repository.ClaimInventory(ctx, kind)
	if err != nil || claim == nil {
		return err
	}
	if !claim.Loaded {
		items, next, err := r.listPage(ctx, *claim)
		if err != nil {
			return err
		}
		if err = r.Repository.StoreInventoryPage(ctx, *claim, items, next); err != nil {
			return err
		}
		claim.Items, claim.Next, claim.Loaded = items, next, true
	}
	for claim.Position < len(claim.Items) {
		item := claim.Items[claim.Position]
		if err = r.reconcileItem(ctx, claim.Kind, item); err != nil {
			return err
		}
		if err = r.Repository.AdvanceInventoryItem(ctx, *claim); err != nil {
			return err
		}
		claim.Position++
	}
	return r.Repository.AdvanceInventory(ctx, *claim, claim.Next)
}

func (r Reconciler) listPage(ctx context.Context, claim InventoryPage) ([]InventoryItem, string, error) {
	if claim.Kind == "OBJECTS" {
		page, err := r.Blobs.Objects(ctx, claim.Cursor)
		if err != nil {
			return nil, "", err
		}
		items := make([]InventoryItem, 0, len(page.Items))
		for _, item := range page.Items {
			items = append(items, InventoryItem{Key: item.Key})
		}
		return items, page.Next, nil
	}
	page, err := r.Blobs.MultipartPage(ctx, claim.Cursor)
	if err != nil {
		return nil, "", err
	}
	items := make([]InventoryItem, 0, len(page.Items))
	for _, item := range page.Items {
		items = append(items, InventoryItem{Key: item.Key, MultipartID: item.ID})
	}
	return items, page.Next, nil
}

func (r Reconciler) reconcileItem(ctx context.Context, kind string, item InventoryItem) error {
	if kind == "OBJECTS" {
		return r.deleteRetired(ctx, item.Key)
	}
	deletion, err := r.Repository.RetiredKey(ctx, item.Key)
	if err != nil || deletion == nil {
		return err
	}
	if deletion.Key != item.Key {
		return fault.New("state_conflict")
	}
	return r.Blobs.Abort(ctx, item.Key, item.MultipartID)
}

func (r Reconciler) reconcileRetired(ctx context.Context) error {
	objects, err := r.Repository.RetiredCandidates(ctx)
	if err != nil {
		return err
	}
	var failure error
	for _, object := range objects {
		if ctx.Err() != nil {
			return errors.Join(failure, ctx.Err())
		}
		deletion, err := r.Repository.ClaimRetired(ctx, object)
		if err == nil && deletion != nil {
			if deletion.Key != object.Key || deletion.OwnerID != object.OwnerID || deletion.BlobID != object.BlobID {
				err = fault.New("state_conflict")
			} else {
				err = r.repairRetired(ctx, *deletion)
			}
		}
		failure = errors.Join(failure, err)
	}
	return failure
}

func (r Reconciler) repairRetired(ctx context.Context, deletion DeleteClaim) error {
	if r.Safety == nil {
		return fault.New("dependency_unavailable")
	}
	uploads, err := r.Blobs.ExactMultiparts(ctx, deletion.Key)
	if err != nil {
		return err
	}
	if len(uploads) > InventoryMultipartLimit {
		return fault.New("dependency_unavailable")
	}
	var failure error
	for _, upload := range uploads {
		if ctx.Err() != nil {
			return errors.Join(failure, ctx.Err())
		}
		if upload.Key != deletion.Key || upload.ID == "" {
			return fault.New("state_conflict")
		}
		failure = errors.Join(failure, r.Blobs.Abort(ctx, upload.Key, upload.ID))
	}
	if failure != nil {
		return failure
	}
	// Do not settle storage while additional multipart attempts remain. The
	// next pass resumes from the remaining first page after earlier aborts.
	remaining, err := r.Blobs.ExactMultiparts(ctx, deletion.Key)
	if err != nil {
		return err
	}
	if len(remaining) != 0 {
		return fault.New("dependency_unavailable")
	}
	return r.deleteClaim(ctx, deletion)
}

func (r Reconciler) deletionSafe(ctx context.Context, claim DeleteClaim) error {
	if r.Safety == nil {
		return fault.New("dependency_unavailable")
	}
	return r.Safety.CheckDeletion(ctx, claim)
}

func (r Reconciler) deleteRetired(ctx context.Context, key string) error {
	deletion, err := r.Repository.RetiredKey(ctx, key)
	if err != nil || deletion == nil {
		return err
	}
	if deletion.Key != key {
		return fault.New("state_conflict")
	}
	return r.deleteClaim(ctx, *deletion)
}

func (r Reconciler) deleteClaim(ctx context.Context, deletion DeleteClaim) error {
	if err := r.deletionSafe(ctx, deletion); err != nil {
		return err
	}
	if err := r.Blobs.Delete(ctx, deletion.Key); err != nil {
		return err
	}
	_, err := r.Blobs.Head(ctx, deletion.Key)
	if fault.Code(err) != "resource_not_found" {
		if err != nil {
			return err
		}
		return fault.New("dependency_unavailable")
	}
	return r.Repository.ConfirmBlobDeleted(ctx, deletion)
}
