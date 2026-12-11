package attachment

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

type Authority interface {
	Action(context.Context, string, string) (wire.Action, error)
}
type Repository interface {
	ApplyAction(context.Context, wire.Action) (wire.ActionReceipt, error)
}
type Service struct {
	Authority  Authority
	Repository Repository
	Epoch      string
}

func (s Service) Apply(ctx context.Context, action wire.Action) (wire.ActionReceipt, error) {
	if err := Validate(action, s.Epoch); err != nil {
		return wire.ActionReceipt{}, err
	}
	proof, err := s.Authority.Action(ctx, action.ID, action.Fence.OwnerID)
	if err != nil {
		return wire.ActionReceipt{}, err
	}
	if proof != action {
		return wire.ActionReceipt{}, fault.New("state_conflict")
	}
	return s.Repository.ApplyAction(ctx, action)
}
func Validate(action wire.Action, epoch string) error {
	f := action.Fence
	for _, id := range []string{action.ID, f.AssetID, f.UploadID, f.OwnerID, f.MemoryID, f.RecoveryEpoch} {
		if !upload.ValidID(id) {
			return fault.New("invalid_request")
		}
	}
	if f.RecoveryEpoch != epoch || f.AssetGeneration < 1 || f.MemoryGeneration < 1 || f.OwnerGeneration < 1 {
		return fault.New("state_conflict")
	}
	if !action.Valid() {
		return fault.New("invalid_request")
	}
	return nil
}
func Hash(action wire.Action) ([]byte, string) {
	raw, _ := json.Marshal(action)
	sum := sha256.Sum256(raw)
	return sum[:], hex.EncodeToString(sum[:])
}

type HTTPAuthority struct{ RPC servicehttp.RPC }

func (a HTTPAuthority) Action(ctx context.Context, id, owner string) (wire.Action, error) {
	if !upload.ValidID(id) || !upload.ValidID(owner) {
		return wire.Action{}, fault.New("invalid_request")
	}
	var out wire.Action
	err := a.RPC.Call(ctx, "GET", "/internal/v1/attachment-actions/"+id+"?owner_id="+owner, "", nil, &out)
	if err != nil {
		return wire.Action{}, err
	}
	if out.ID != id || out.Fence.OwnerID != owner || !out.Valid() {
		return wire.Action{}, fault.New("dependency_unavailable")
	}
	return out, nil
}
