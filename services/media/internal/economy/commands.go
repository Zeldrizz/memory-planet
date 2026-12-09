package economy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	wire "memoryplanet/contracts/economy"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

type Identity interface {
	Status(context.Context, string) (identity.AccountStatus, error)
}
type Commands interface {
	ApplyEconomyCommand(context.Context, wire.Admission, identity.AccountStatus) (wire.Receipt, error)
}
type Service struct {
	Authority  servicehttp.RPC
	Identity   Identity
	Repository Commands
	Epoch      string
}

func Hash(admission wire.Admission) ([]byte, string) {
	raw, _ := json.Marshal(admission)
	digest := sha256.Sum256(raw)
	return digest[:], hex.EncodeToString(digest[:])
}
func ValidAdmission(admission wire.Admission, epoch string) bool {
	f := admission.Fence
	for _, id := range []string{admission.ID, f.OwnerID, f.AssetID, f.UploadID, f.MemoryID, f.RecoveryEpoch, admission.ManifestID} {
		if !upload.ValidID(id) {
			return false
		}
	}
	return admission.Version > 0 && f.AssetGeneration > 0 && f.MemoryGeneration > 0 &&
		f.OwnerGeneration > 0 &&
		f.RecoveryEpoch == epoch &&
		((admission.Cancel && admission.VariantID == "") || (!admission.Cancel && upload.ValidID(admission.VariantID)))
}
func (s Service) Apply(ctx context.Context, id, owner string) (wire.Receipt, error) {
	var out wire.Receipt
	if !upload.ValidID(id) || !upload.ValidID(owner) {
		return out, fault.New("invalid_request")
	}
	var admission wire.Admission
	if err := s.Authority.Call(
		ctx,
		"GET",
		"/internal/v1/economy-commands/"+id+"?owner_id="+owner,
		"",
		nil,
		&admission,
	); err != nil {
		return out, err
	}
	if admission.ID != id || admission.Fence.OwnerID != owner || !ValidAdmission(admission, s.Epoch) {
		return out, fault.New("state_conflict")
	}
	status, err := s.Identity.Status(ctx, admission.Fence.OwnerID)
	if err != nil {
		return out, err
	}
	return s.Repository.ApplyEconomyCommand(ctx, admission, status)
}
