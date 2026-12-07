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
	Action(context.Context, string) (wire.Action, error)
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
	proof, err := s.Authority.Action(ctx, action.ID)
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
	if action.Reason != "" &&
		(action.Kind != "CANCEL_UPLOAD" || (action.Reason != "EXPIRED" && action.Reason != "REJECTED")) {
		return fault.New("invalid_request")
	}
	switch action.Kind {
	case "CANCEL_UPLOAD", "DETACH":
		if action.NextGeneration != 0 {
			return fault.New("invalid_request")
		}
	case "REPROCESS":
		if action.NextGeneration != f.AssetGeneration+1 {
			return fault.New("invalid_request")
		}
	default:
		return fault.New("invalid_request")
	}
	if action.ManifestID != "" && !upload.ValidID(action.ManifestID) {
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

func (a HTTPAuthority) Action(ctx context.Context, id string) (wire.Action, error) {
	var out wire.Action
	err := a.RPC.Call(ctx, "GET", "/internal/v1/attachment-actions/"+id, "", nil, &out)
	return out, err
}
