package storagecheck

import (
	"errors"
	"reflect"

	actionpolicy "memoryplanet/media/internal/attachment"
)

// Reconcile only the two transient differences caused by a proved reprocess.
// Memories first queues a command for the next generation. Media then accepts
// it and clears the old manifest before delivering the first new result.
func reconcileReprocess(want, got *attachment, epoch string) error {
	action := want.reprocess
	if action == nil {
		if got.reprocess != nil {
			return errors.New("physical reprocess has no logical instruction")
		}
		return nil
	}
	f := action.Fence
	if actionpolicy.Validate(*action, epoch) != nil || action.Kind != "REPROCESS" ||
		f.AssetID != want.id || f.OwnerID != want.owner || f.MemoryID != want.memory || f.UploadID != want.upload ||
		f.OwnerGeneration != want.ownerGeneration || f.MemoryGeneration != want.memoryGeneration ||
		action.NextGeneration != want.generation {
		return errors.New("logical reprocess does not match the live attachment fence")
	}
	if f.AssetGeneration == got.generation {
		if want.actionReceipt != nil || got.delivery ||
			!initialReprocessSlot(*want, *got, action.ManifestID) ||
			(got.state != "READY" && got.state != "FAILED") || got.descriptor.ManifestID != action.ManifestID {
			return errors.New("reprocess has an invalid pending instruction or previous manifest")
		}
		got.generation, got.revision, got.state = want.generation, 0, want.state
		got.descriptor.Variants = nil
		got.failure = ""
	} else {
		if got.generation != action.NextGeneration || got.reprocess == nil || *got.reprocess != *action {
			return errors.New("physical reprocess differs from the logical instruction")
		}
		if r := want.actionReceipt; r != nil {
			_, digest := actionpolicy.Hash(*action)
			if !r.Valid() || r.ID != action.ID || r.ActionHash != digest ||
				(r.State != got.actionState && !(r.State == "ACCEPTED" && got.actionState == "COMPLETE")) {
				return errors.New("reprocess receipt differs from the physical outcome")
			}
		}
		if want.revision == 0 && got.state == "VERIFYING" && !got.delivery {
			if got.actionState != "ACCEPTED" || !initialReprocessSlot(*want, *got, action.ManifestID) {
				return errors.New("reprocess is missing its initial physical state")
			}
			want.revision, want.descriptor.ManifestID = got.revision, ""
		}
	}
	want.reprocess, got.reprocess, want.actionReceipt, got.actionState = nil, nil, nil, ""
	return nil
}

func initialReprocessSlot(want, got attachment, priorManifest string) bool {
	descriptor := got.descriptor
	descriptor.ManifestID, descriptor.Variants = priorManifest, nil
	return want.state == "VERIFYING" && want.revision == 0 && want.failure == "" &&
		descriptor.OriginalAvailable && reflect.DeepEqual(want.descriptor, descriptor) &&
		want.memoryGeneration == got.memoryGeneration
}
