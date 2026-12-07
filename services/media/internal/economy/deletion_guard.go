package economy

import (
	"context"

	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/storage"
	"memoryplanet/platform/fault"
)

type SafetyRepository interface {
	RetainedForDeletion(context.Context, storage.DeleteClaim) ([]Copy, bool, error)
}
type DeletionGuard struct {
	Repository SafetyRepository
	Blobs      blob.Store
}

func (g DeletionGuard) CheckDeletion(ctx context.Context, claim storage.DeleteClaim) error {
	copies, required, err := g.Repository.RetainedForDeletion(ctx, claim)
	if err != nil || !required {
		return err
	}
	valid, err := VerifyCopies(ctx, g.Blobs, copies)
	if err != nil {
		return err
	}
	if !valid {
		return fault.New("dependency_unavailable")
	}
	return nil
}
