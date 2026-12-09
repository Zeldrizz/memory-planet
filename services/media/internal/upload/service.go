// Package upload coordinates physical preparation. Every dependency read occurs
// before the short quota transaction; retries preserve the original fence.
package upload

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"time"

	"github.com/google/uuid"

	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

type Identity interface {
	Status(context.Context, string) (identity.AccountStatus, error)
}
type Memories interface {
	Preparation(context.Context, string, string) (wire.Preparation, error)
}
type Repository interface {
	PrepareUpload(context.Context, wire.Preparation, identity.AccountStatus) (wire.Prepared, error)
	PreparedUpload(context.Context, string, string, identity.AccountStatus) (wire.Public, error)
}
type Service struct {
	Archives     ArchiveAuthority
	Identity     Identity
	Memories     Memories
	Repository   Repository
	Epoch        string
	MaxFileBytes int64
}

func (s Service) Prepare(ctx context.Context, input wire.Preparation) (wire.Prepared, error) {
	if err := ValidatePreparation(input, s.Epoch, s.MaxFileBytes); err != nil {
		return wire.Prepared{}, err
	}
	status, err := s.Identity.Status(ctx, input.Fence.OwnerID)
	if err != nil {
		return wire.Prepared{}, err
	}
	if !Active(status, input.Fence.OwnerID) || status.Generation != input.Fence.OwnerGeneration {
		return wire.Prepared{}, fault.New("state_conflict")
	}
	proof, err := s.Memories.Preparation(ctx, input.Fence.UploadID, input.Fence.OwnerID)
	if err != nil {
		return wire.Prepared{}, err
	}
	if Digest(proof) != Digest(input) {
		return wire.Prepared{}, fault.New("state_conflict")
	}
	if input.Import != nil {
		if s.Archives == nil {
			return wire.Prepared{}, fault.New("dependency_unavailable")
		}
		archive, err := s.Archives.Proof(ctx, input.Import.ID, input.Fence.OwnerID)
		if err != nil {
			return wire.Prepared{}, err
		}
		if archive.Workflow != input.Import.Workflow || archive.Closed || archive.State != "APPLYING" ||
			!archive.ExpiresAt.After(time.Now()) {
			return wire.Prepared{}, fault.New("state_conflict")
		}
	}
	return s.Repository.PrepareUpload(ctx, input, status)
}

func (s Service) Public(ctx context.Context, id, owner string) (wire.Public, error) {
	if !ValidID(id) || !ValidID(owner) {
		return wire.Public{}, fault.New("invalid_request")
	}
	status, err := s.Identity.Status(ctx, owner)
	if err != nil {
		return wire.Public{}, err
	}
	if !Active(status, owner) {
		return wire.Public{}, fault.New("resource_not_found")
	}
	return s.Repository.PreparedUpload(ctx, id, owner, status)
}

func Active(status identity.AccountStatus, owner string) bool {
	return status.ID == owner && status.State == "ACTIVE" && status.Provisioned &&
		!status.Blocked && status.Generation > 0 && status.Version > 0
}
func ValidID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}
func ValidatePreparation(in wire.Preparation, epoch string, maximum int64) error {
	f := in.Fence
	for _, id := range []string{f.AssetID, f.UploadID, f.MemoryID, f.OwnerID, f.RecoveryEpoch} {
		if !ValidID(id) {
			return fault.New("invalid_request")
		}
	}
	if f.RecoveryEpoch != epoch || f.AssetGeneration < 1 || f.MemoryGeneration < 1 ||
		f.OwnerGeneration < 1 || len(in.RequestHash) != sha256.Size {
		return fault.New("state_conflict")
	}
	if ref := in.Import; ref != nil {
		if !ValidID(ref.ID) || !ValidID(ref.ItemKey) || !ValidID(ref.FileKey) || ref.Kind != "IMPORT" ||
			ref.OwnerID != f.OwnerID ||
			ref.OwnerGeneration != f.OwnerGeneration ||
			ref.RecoveryEpoch != f.RecoveryEpoch ||
			ref.Generation < 1 {
			return fault.New("invalid_request")
		}
	}
	normalized := in.Input
	if err := Validate(&normalized, maximum); err != nil {
		return err
	}
	if normalized != in.Input || Kind(in.Input) != in.Kind {
		return fault.New("invalid_request")
	}
	return nil
}
func Digest(in wire.Preparation) [sha256.Size]byte {
	data, _ := json.Marshal(in)
	return sha256.Sum256(data)
}
func SameReceipt(in wire.Preparation, receipt wire.Prepared) bool {
	return in.Fence == receipt.Fence && bytes.Equal(in.RequestHash, receipt.RequestHash)
}
func Reservation(in wire.Input) int64 {
	switch Kind(in) {
	case "ATTACHMENT":
		return in.Bytes
	case "IMAGE":
		return in.Bytes + 16<<20
	default:
		return in.Bytes + min(in.Bytes*2+32<<20, 2<<30)
	}
}

type HTTPMemories struct{ RPC servicehttp.RPC }

func (m HTTPMemories) Preparation(ctx context.Context, id, owner string) (wire.Preparation, error) {
	if !ValidID(id) || !ValidID(owner) {
		return wire.Preparation{}, fault.New("invalid_request")
	}
	var out wire.Preparation
	err := m.RPC.Call(ctx, "GET", "/internal/v1/upload-sagas/"+id+"?owner_id="+owner, "", nil, &out)
	if err != nil {
		return wire.Preparation{}, err
	}
	if out.Fence.OwnerID != owner || out.Fence.UploadID != id {
		return wire.Preparation{}, fault.New("dependency_unavailable")
	}
	return out, nil
}
