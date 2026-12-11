package uploads

import (
	"crypto/sha256"
	"errors"

	"github.com/google/uuid"
)

// RebindPreparation advances the serving fence of an admitted upload.
// The caller verifies the source owner and any archive admission. The
// original request hash, file and reservation identity remain immutable.
func RebindPreparation(in Preparation, source, target string) (Preparation, error) {
	f := in.Fence
	for _, value := range []string{source, target, f.AssetID, f.UploadID, f.MemoryID, f.OwnerID} {
		id, err := uuid.Parse(value)
		if err != nil || id == uuid.Nil || id.String() != value {
			return Preparation{}, errors.New("invalid staged upload identifier")
		}
	}
	if source == target || f.RecoveryEpoch != source || f.AssetGeneration < 1 ||
		f.MemoryGeneration < 1 || f.OwnerGeneration < 1 || len(in.RequestHash) != sha256.Size {
		return Preparation{}, errors.New("invalid staged upload lineage")
	}
	if ref := in.Import; ref != nil {
		for _, value := range []string{ref.ID, ref.ItemKey, ref.FileKey} {
			id, err := uuid.Parse(value)
			if err != nil || id == uuid.Nil || id.String() != value {
				return Preparation{}, errors.New("invalid staged import identifier")
			}
		}
		if ref.RecoveryEpoch != source || ref.OwnerID != f.OwnerID ||
			ref.OwnerGeneration != f.OwnerGeneration || ref.Kind != "IMPORT" || ref.Generation < 1 {
			return Preparation{}, errors.New("invalid staged import lineage")
		}
		bound := *ref
		bound.RecoveryEpoch = target
		in.Import = &bound
	}
	in.Fence.RecoveryEpoch = target
	return in, nil
}
