package archiveio

import (
	"context"
	"time"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/storage"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

type Repository interface {
	ArchiveGarbage(context.Context, wire.Workflow) ([]string, error)
	ClaimBlobDelete(context.Context, string, string) (storage.DeleteClaim, error)
	ConfirmBlobDeleted(context.Context, storage.DeleteClaim) error

	ArchiveDownload(
		context.Context,
		wire.Workflow,
		string,
		identity.AccountStatus,
	) (processing.Content, error)
	AllocateArchiveOutput(context.Context, wire.OutputRequest, identity.AccountStatus) (wire.Output, error)
	BeginArchiveWrite(context.Context, wire.Workflow, string, int64, identity.AccountStatus) (Write, error)
	FinishArchiveWrite(context.Context, Write, bool) error
	PublishArchiveOutput(context.Context, Write, identity.AccountStatus) (wire.Output, error)

	EstimateArchive(context.Context, wire.EstimateRequest, identity.AccountStatus) (wire.Estimate, error)
	ReserveArchive(context.Context, wire.ReservationRequest, identity.AccountStatus) (wire.Reservation, error)
	RetainArchive(context.Context, wire.Workflow, identity.AccountStatus) (wire.CloseReceipt, error)
	CloseArchive(context.Context, wire.Workflow, identity.AccountStatus) (wire.CloseReceipt, error)
	ResolveArchiveSource(context.Context, wire.SourceRequest, identity.AccountStatus) (wire.Source, error)
	ArchiveSourceContent(context.Context, wire.SourceQuery, identity.AccountStatus) (Content, error)
}
type Identity interface {
	Status(context.Context, string) (identity.AccountStatus, error)
}
type Authority interface {
	Proof(context.Context, string, string) (wire.Proof, error)
}
type Inclusion interface {
	Check(context.Context, wire.InclusionQuery) (wire.Inclusion, error)
}
type Service struct {
	Safety     storage.DeletionSafety
	Blobs      ArchiveBlobs
	Repository Repository
	Identity   Identity
	Authority  Authority
	Memories   Inclusion
	Epoch      string
}

// Canonical proof acquisition is not a SQL lock: the permanent local workflow
// row additionally fences a previously authorized RPC arriving after close.
func (s Service) admit(ctx context.Context, w wire.Workflow, mode string) (identity.AccountStatus, error) {
	var status identity.AccountStatus
	if err := Validate(w, s.Epoch); err != nil {
		return status, err
	}
	proof, err := s.Authority.Proof(ctx, w.ID, w.OwnerID)
	if err != nil {
		return status, err
	}
	if proof.Workflow != w {
		return status, fault.New("state_conflict")
	}
	if mode == "close" {
		if !proof.Closed {
			return status, fault.New("state_conflict")
		}
	} else {
		if proof.Closed || !proof.ExpiresAt.After(time.Now()) {
			return status, fault.New("state_conflict")
		}
		switch mode {
		case "download":
			if w.Kind != "EXPORT" || proof.State != "READY" {
				return status, fault.New("resource_not_found")
			}

		case "retain":
			if proof.State != "READY" && proof.State != "COMPLETED" && proof.State != "PARTIAL" {
				return status, fault.New("state_conflict")
			}
		case "source":
			if w.Kind != "EXPORT" || (proof.State != "PENDING" && proof.State != "RUNNING") {
				return status, fault.New("state_conflict")
			}
		case "reserve":
			switch proof.State {
			case "PENDING", "RUNNING", "UPLOADING", "VALIDATING", "READY_TO_APPLY", "APPLYING":
			default:
				return status, fault.New("state_conflict")
			}
		default:
			return status, fault.New("invalid_request")
		}
	}
	status, err = s.Identity.Status(ctx, w.OwnerID)
	if err != nil {
		return status, err
	}
	if status.ID != w.OwnerID || status.Generation < w.OwnerGeneration ||
		(mode != "close" && (!upload.Active(status, w.OwnerID) || status.Generation != w.OwnerGeneration)) {
		return status, fault.New("state_conflict")
	}
	return status, nil
}
func (s Service) Reserve(ctx context.Context, q wire.ReservationRequest) (wire.Reservation, error) {
	status, err := s.admit(ctx, q.Workflow, "reserve")
	if err != nil {
		return wire.Reservation{}, err
	}
	return s.Repository.ReserveArchive(ctx, q, status)
}
func (s Service) Retain(ctx context.Context, w wire.Workflow) (wire.CloseReceipt, error) {
	status, err := s.admit(ctx, w, "retain")
	if err != nil {
		return wire.CloseReceipt{}, err
	}
	return s.Repository.RetainArchive(ctx, w, status)
}
func (s Service) Close(ctx context.Context, w wire.Workflow) (wire.CloseReceipt, error) {
	status, err := s.admit(ctx, w, "close")
	if err != nil {
		return wire.CloseReceipt{}, err
	}
	receipt, err := s.Repository.CloseArchive(ctx, w, status)
	if err != nil || receipt.Complete {
		return receipt, err
	}
	if err = s.clean(ctx, w); err != nil {
		return receipt, err
	}
	return s.Repository.CloseArchive(ctx, w, status)
}
func (s Service) Resolve(ctx context.Context, q wire.SourceRequest) (wire.Source, error) {
	if q.Slot.Fence.OwnerID != q.OwnerID || !upload.ValidID(q.Slot.Fence.MemoryID) ||
		!upload.ValidID(q.Slot.Fence.AssetID) {
		return wire.Source{}, fault.New("invalid_request")
	}
	_, err := s.admit(ctx, q.Workflow, "source")
	if err != nil {
		return wire.Source{}, err
	}
	allowed, err := s.Memories.Check(
		ctx,
		wire.InclusionQuery{
			Workflow: q.Workflow,
			MemoryID: q.Slot.Fence.MemoryID,
			AssetID:  q.Slot.Fence.AssetID,
		},
	)
	if err != nil {
		return wire.Source{}, err
	}
	if !allowed.Allowed {
		return wire.Source{
			AssetID:  q.Slot.Fence.AssetID,
			MemoryID: q.Slot.Fence.MemoryID,
			Skipped:  "deleted_before_inclusion",
		}, nil
	}
	status, err := s.admit(ctx, q.Workflow, "source")
	if err != nil {
		return wire.Source{}, err
	}
	return s.Repository.ResolveArchiveSource(ctx, q, status)
}
func (s Service) Content(ctx context.Context, q wire.SourceQuery) (Content, error) {
	status, err := s.admit(ctx, q.Workflow, "source")
	if err != nil {
		return Content{}, err
	}
	content, err := s.Repository.ArchiveSourceContent(ctx, q, status)
	if err != nil {
		return Content{}, err
	}
	allowed, err := s.Memories.Check(
		ctx,
		wire.InclusionQuery{
			Workflow: q.Workflow,
			MemoryID: content.Source.MemoryID,
			AssetID:  content.Source.AssetID,
		},
	)
	if err != nil {
		return Content{}, err
	}
	if !allowed.Allowed {
		return Content{}, fault.New("resource_not_found")
	}
	status, err = s.admit(ctx, q.Workflow, "source")
	if err != nil {
		return Content{}, err
	}
	return s.Repository.ArchiveSourceContent(ctx, q, status)
}

type HTTPAuthority struct{ RPC servicehttp.RPC }

func (h HTTPAuthority) Proof(ctx context.Context, id, owner string) (wire.Proof, error) {
	if !upload.ValidID(id) || !upload.ValidID(owner) {
		return wire.Proof{}, fault.New("invalid_request")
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

type HTTPInclusion struct{ RPC servicehttp.RPC }

func (h HTTPInclusion) Check(ctx context.Context, q wire.InclusionQuery) (wire.Inclusion, error) {
	var out wire.Inclusion
	err := h.RPC.Call(ctx, "POST", "/internal/v1/export-snapshots/"+q.ID+"/inclusion", "", q, &out)
	return out, err
}

func (s Service) Estimate(ctx context.Context, q wire.EstimateRequest) (wire.Estimate, error) {
	status, err := s.admit(ctx, q.Workflow, "source")
	if err != nil {
		return wire.Estimate{}, err
	}
	return s.Repository.EstimateArchive(ctx, q, status)
}
