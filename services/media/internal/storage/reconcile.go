package storage

import (
	"context"
	"time"

	"memoryplanet/media/internal/blob"
	"memoryplanet/platform/fault"
)

type InventoryPage struct{ Kind, Cursor, Lease, Epoch string }
type InventoryRepository interface {
	RetiredCandidates(context.Context) ([]string, error)
	ClaimInventory(context.Context, string) (*InventoryPage, error)
	AdvanceInventory(context.Context, InventoryPage, string) error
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
		keys, err := r.Repository.RetiredCandidates(ctx)
		if err != nil {
			return err
		}
		for _, key := range keys {
			if err = r.deleteRetired(ctx, key); err != nil {
				return err
			}
		}
		return nil
	}
	claim, err := r.Repository.ClaimInventory(ctx, kind)
	if err != nil || claim == nil {
		return err
	}
	next := ""
	if kind == "OBJECTS" {
		page, err := r.Blobs.Objects(ctx, claim.Cursor)
		if err != nil {
			return err
		}
		next = page.Next
		for _, item := range page.Items {
			if err = r.deleteRetired(ctx, item.Key); err != nil {
				return err
			}
		}
	} else {
		page, err := r.Blobs.MultipartPage(ctx, claim.Cursor)
		if err != nil {
			return err
		}
		next = page.Next
		for _, item := range page.Items {
			deletion, err := r.Repository.RetiredKey(ctx, item.Key)
			if err != nil {
				return err
			}
			if deletion == nil {
				continue
			}
			if err = r.Blobs.Abort(ctx, item.Key, item.ID); err != nil {
				return err
			}
		}
	}
	return r.Repository.AdvanceInventory(ctx, *claim, next)
}

func (r Reconciler) deleteRetired(ctx context.Context, key string) error {
	deletion, err := r.Repository.RetiredKey(ctx, key)
	if err != nil || deletion == nil {
		return err
	}
	if r.Safety == nil {
		return fault.New("dependency_unavailable")
	}
	if err = r.Safety.CheckDeletion(ctx, *deletion); err != nil {
		return err
	}
	if err = r.Blobs.Delete(ctx, key); err != nil {
		return err
	}
	_, err = r.Blobs.Head(ctx, key)
	if fault.Code(err) != "resource_not_found" {
		if err != nil {
			return err
		}
		return fault.New("dependency_unavailable")
	}
	return r.Repository.ConfirmBlobDeleted(ctx, *deletion)
}
