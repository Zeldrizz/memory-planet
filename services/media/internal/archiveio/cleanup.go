package archiveio

import (
	"context"

	wire "memoryplanet/contracts/archives"
	"memoryplanet/platform/fault"
)

func (s Service) clean(ctx context.Context, w wire.Workflow) error {
	ids, err := s.Repository.ArchiveGarbage(ctx, w)
	if err != nil {
		return err
	}
	for _, id := range ids {
		claim, err := s.Repository.ClaimBlobDelete(ctx, w.OwnerID, id)
		if err != nil {
			return err
		}
		if s.Safety == nil {
			return fault.New("dependency_unavailable")
		}
		if err = s.Safety.CheckDeletion(ctx, claim); err != nil {
			return err
		}
		multiparts, err := s.Blobs.Multiparts(ctx, claim.Key)
		if err != nil {
			return err
		}
		for _, part := range multiparts {
			if part.Key == claim.Key {
				if err = s.Blobs.Abort(ctx, part.Key, part.ID); err != nil {
					return err
				}
			}
		}
		if err = s.Blobs.Delete(ctx, claim.Key); err != nil {
			return err
		}
		_, err = s.Blobs.Head(ctx, claim.Key)
		if fault.Code(err) != "resource_not_found" {
			if err != nil {
				return err
			}
			return fault.New("dependency_unavailable")
		}
		if err = s.Repository.ConfirmBlobDeleted(ctx, claim); err != nil {
			return err
		}
	}
	return nil
}
