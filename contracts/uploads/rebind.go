package uploads

import (
	"crypto/sha256"
	"errors"

	"github.com/google/uuid"
)

// RebindPreparation advances the lineage of an ordinary upload admitted
// before a planned cutover. It does not change the reservation identity,
// file, or request hash. Imports require the archive's separate receipt.
func RebindPreparation(in Preparation, source, target string) (Preparation, error) {
	f := in.Fence
	for _, value := range []string{source, target, f.AssetID, f.UploadID, f.MemoryID, f.OwnerID} {
		id, err := uuid.Parse(value)
		if err != nil || id == uuid.Nil || id.String() != value {
			return Preparation{}, errors.New("invalid staged upload identifier")
		}
	}
	if source == target || f.RecoveryEpoch != source || f.AssetGeneration < 1 ||
		f.MemoryGeneration < 1 || f.OwnerGeneration < 1 || in.Import != nil || len(in.RequestHash) != sha256.Size {
		return Preparation{}, errors.New("invalid staged upload lineage")
	}
	in.Fence.RecoveryEpoch = target
	return in, nil
}
