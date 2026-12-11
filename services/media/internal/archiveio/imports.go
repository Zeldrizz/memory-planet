package archiveio

import (
	"context"
	"time"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

type ImportRepository interface {
	PrepareImportSource(
		context.Context,
		wire.ImportSourceRequest,
		identity.AccountStatus,
	) (processing.Upload, error)
	ImportSourceUpload(context.Context, wire.Workflow, identity.AccountStatus) (processing.Upload, error)
	ImportSourceContent(context.Context, wire.Workflow, identity.AccountStatus) (processing.Content, error)
}
type ImportService struct {
	Storage    Service
	Repository ImportRepository
}

func (s ImportService) admit(
	ctx context.Context,
	w wire.Workflow,
	mode string,
) (identity.AccountStatus, error) {
	var status identity.AccountStatus
	if err := Validate(w, s.Storage.Epoch); err != nil {
		return status, err
	}
	if w.Kind != "IMPORT" {
		return status, fault.New("invalid_request")
	}
	proof, err := s.Storage.Authority.Proof(ctx, w.ID, w.OwnerID)
	if err != nil {
		return status, err
	}
	if proof.Workflow != w {
		return status, fault.New("state_conflict")
	}
	if mode != "read" {
		if proof.Closed || !proof.ExpiresAt.After(time.Now()) {
			return status, fault.New("state_conflict")
		}
		if mode == "transfer" && proof.State != "UPLOADING" {
			fresh, err := s.Storage.Identity.Status(ctx, w.OwnerID)
			if err != nil {
				return status, err
			}
			existing, err := s.Repository.ImportSourceUpload(ctx, w, fresh)
			if err != nil {
				return status, err
			}
			if existing.State != "STORED" {
				return status, fault.New("state_conflict")
			}
		}
		if mode == "apply" && proof.State != "APPLYING" {
			return status, fault.New("state_conflict")
		}
		if mode == "write" && proof.State != "UPLOADING" {
			return status, fault.New("state_conflict")
		}
		if mode == "content" && proof.State != "VALIDATING" && proof.State != "APPLYING" {
			return status, fault.New("state_conflict")
		}
	}
	status, err = s.Storage.Identity.Status(ctx, w.OwnerID)
	if err != nil {
		return status, err
	}
	if !upload.Active(status, w.OwnerID) || status.Generation != w.OwnerGeneration {
		return status, fault.New("operation_not_allowed")
	}
	return status, nil
}
func (s ImportService) Prepare(ctx context.Context, q wire.ImportSourceRequest) (processing.Upload, error) {
	status, err := s.admit(ctx, q.Workflow, "write")
	if err != nil {
		return processing.Upload{}, err
	}
	return s.Repository.PrepareImportSource(ctx, q, status)
}
func (s ImportService) Read(ctx context.Context, w wire.Workflow) (processing.Upload, error) {
	status, err := s.admit(ctx, w, "read")
	if err != nil {
		return processing.Upload{}, err
	}
	return s.Repository.ImportSourceUpload(ctx, w, status)
}
func (s ImportService) Content(ctx context.Context, w wire.Workflow) (processing.Content, error) {
	status, err := s.admit(ctx, w, "content")
	if err != nil {
		return processing.Content{}, err
	}
	return s.Repository.ImportSourceContent(ctx, w, status)
}

func (s ImportService) Access(
	ctx context.Context,
	w wire.Workflow,
	id, owner string,
	write bool,
) (uploads.Access, error) {
	out := uploads.Access{Archive: &w, Mutable: write}
	if owner != w.OwnerID || !upload.ValidID(id) {
		return out, fault.New("resource_not_found")
	}
	mode := "read"
	if write {
		mode = "transfer"
	}
	if _, err := s.admit(ctx, w, mode); err != nil {
		return out, err
	}
	out.Fence.OwnerID = owner
	out.Fence.UploadID = id
	out.Fence.OwnerGeneration = w.OwnerGeneration
	out.Fence.RecoveryEpoch = w.RecoveryEpoch
	return out, nil
}
