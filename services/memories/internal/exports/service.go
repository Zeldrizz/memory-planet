// Package exports exposes immutable logical snapshots to the archive owner.
// Workflow and account proofs are fetched before opening an SQL transaction.
package exports

import (
	"context"
	"time"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

type Identity interface {
	Status(context.Context, string) (identity.AccountStatus, error)
}
type Authority interface {
	Proof(context.Context, string, string) (wire.Proof, error)
}
type Repository interface {
	CreateExportSnapshot(context.Context, wire.Workflow, identity.AccountStatus) (wire.Snapshot, error)
	ExportSnapshotPage(context.Context, wire.SnapshotQuery, identity.AccountStatus) (wire.SnapshotPage, error)
	ExportInclusion(context.Context, wire.InclusionQuery, identity.AccountStatus) (wire.Inclusion, error)
	CloseExportSnapshot(context.Context, wire.Workflow, identity.AccountStatus) (wire.CloseReceipt, error)
}
type Service struct {
	Repository Repository
	Identity   Identity
	Authority  Authority
	Epoch      string
}

func (s Service) admit(ctx context.Context, w wire.Workflow, closing bool) (identity.AccountStatus, error) {
	var out identity.AccountStatus
	for _, value := range []string{w.ID, w.OwnerID, w.RecoveryEpoch} {
		id, err := uuid.Parse(value)
		if err != nil || id == uuid.Nil || id.String() != value {
			return out, fault.New("invalid_request")
		}
	}
	if w.Kind != "EXPORT" || w.Generation < 1 || w.OwnerGeneration < 1 || w.RecoveryEpoch != s.Epoch {
		return out, fault.New("invalid_request")
	}
	proof, err := s.Authority.Proof(ctx, w.ID, w.OwnerID)
	if err != nil {
		return out, err
	}
	if proof.Workflow != w {
		return out, fault.New("state_conflict")
	}
	if closing {
		switch proof.State {
		case "READY", "FAILED", "CANCELLED", "EXPIRED":
		default:
			if !proof.Closed {
				return out, fault.New("state_conflict")
			}
		}
	} else if proof.Closed || (!proof.ExpiresAt.After(time.Now())) || (proof.State != "PENDING" && proof.State != "RUNNING") {
		return out, fault.New("state_conflict")
	}
	return s.Identity.Status(ctx, w.OwnerID)
}
func (s Service) Create(ctx context.Context, w wire.Workflow) (wire.Snapshot, error) {
	status, err := s.admit(ctx, w, false)
	if err != nil {
		return wire.Snapshot{}, err
	}
	return s.Repository.CreateExportSnapshot(ctx, w, status)
}
func (s Service) Page(ctx context.Context, q wire.SnapshotQuery) (wire.SnapshotPage, error) {
	if q.After < 0 {
		return wire.SnapshotPage{}, fault.New("invalid_request")
	}
	status, err := s.admit(ctx, q.Workflow, false)
	if err != nil {
		return wire.SnapshotPage{}, err
	}
	return s.Repository.ExportSnapshotPage(ctx, q, status)
}
func (s Service) Inclusion(ctx context.Context, q wire.InclusionQuery) (wire.Inclusion, error) {
	if id, err := uuid.Parse(q.MemoryID); err != nil || id == uuid.Nil || id.String() != q.MemoryID {
		return wire.Inclusion{}, fault.New("invalid_request")
	}
	if q.AssetID != "" {
		if id, err := uuid.Parse(q.AssetID); err != nil || id == uuid.Nil || id.String() != q.AssetID {
			return wire.Inclusion{}, fault.New("invalid_request")
		}
	}
	status, err := s.admit(ctx, q.Workflow, false)
	if err != nil {
		return wire.Inclusion{}, err
	}
	return s.Repository.ExportInclusion(ctx, q, status)
}
func (s Service) Close(ctx context.Context, w wire.Workflow) (wire.CloseReceipt, error) {
	status, err := s.admit(ctx, w, true)
	if err != nil {
		return wire.CloseReceipt{}, err
	}
	return s.Repository.CloseExportSnapshot(ctx, w, status)
}

type HTTPAuthority struct{ RPC servicehttp.RPC }

func (h HTTPAuthority) Proof(ctx context.Context, id, owner string) (wire.Proof, error) {
	for _, value := range []string{id, owner} {
		parsed, err := uuid.Parse(value)
		if err != nil || parsed == uuid.Nil || parsed.String() != value {
			return wire.Proof{}, fault.New("invalid_request")
		}
	}
	var out wire.Proof
	err := h.RPC.Call(ctx, "GET", "/internal/v1/workflows/"+id+"?owner_id="+owner, "", nil, &out)
	if err != nil {
		return wire.Proof{}, err
	}
	if out.ID != id || out.OwnerID != owner {
		return wire.Proof{}, fault.New("dependency_unavailable")
	}
	return out, nil
}
