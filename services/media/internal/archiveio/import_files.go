package archiveio

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"time"

	identity "memoryplanet/contracts/identity"
	"memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

type FileWrite struct {
	Write
	Preparation uploads.Preparation
}
type FileReceipt struct {
	UploadID string `json:"upload_id"`
	AssetID  string `json:"asset_id"`
	Stored   bool   `json:"stored"`
}
type FileRepository interface {
	BeginImportFileWrite(
		context.Context,
		uploads.Preparation,
		string,
		int64,
		identity.AccountStatus,
	) (FileWrite, error)
	FinishImportFileWrite(context.Context, FileWrite, bool) error
	PublishImportFile(context.Context, FileWrite, identity.AccountStatus) (FileReceipt, error)
}
type FileBlobs interface {
	PutImport(context.Context, string, io.Reader, int64, string) error
	Read(context.Context, string, string) (io.ReadCloser, blob.Info, error)
}
type FileService struct {
	Imports    ImportService
	Memories   upload.Memories
	Repository FileRepository
	Blobs      FileBlobs
}

func (s FileService) Write(
	ctx context.Context,
	owner, workflowID, uploadID, attempt string,
	generation, size int64,
	input io.Reader,
) (FileReceipt, error) {
	var out FileReceipt
	if !upload.ValidID(owner) || !upload.ValidID(workflowID) || !upload.ValidID(uploadID) || !upload.ValidID(attempt) ||
		generation < 1 ||
		size < 1 ||
		size > MaxBytes {
		return out, fault.New("invalid_request")
	}
	proof, err := s.Memories.Preparation(ctx, uploadID, owner)
	if err != nil {
		return out, err
	}
	ref := proof.Import
	if ref == nil || ref.OwnerID != owner || ref.ID != workflowID || ref.Generation != generation {
		return out, fault.New("state_conflict")
	}
	status, err := s.Imports.admit(ctx, ref.Workflow, "apply")
	if err != nil {
		return out, err
	}
	write, err := s.Repository.BeginImportFileWrite(ctx, proof, attempt, size, status)
	if err != nil {
		return out, err
	}
	if write.Output.Ready {
		return FileReceipt{UploadID: uploadID, AssetID: proof.Fence.AssetID, Stored: true}, nil
	}
	if write.Allowed {
		if err = s.Blobs.PutImport(
			ctx,
			write.Key,
			input,
			write.Output.Bytes,
			write.Output.SHA256,
		); err != nil {
			cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer stop()
			_ = s.Repository.FinishImportFileWrite(cleanup, write, false)
			return out, err
		}
		if err = s.Repository.FinishImportFileWrite(ctx, write, true); err != nil {
			return out, err
		}
	}
	// A lost response never claims success from HEAD. Verify actual immutable
	// bytes before the ordinary processing pipeline can consume the allocation.
	stream, info, err := s.Blobs.Read(ctx, write.Key, "")
	if err != nil {
		return out, err
	}
	sum := sha256.New()
	n, copyErr := io.CopyBuffer(sum, io.LimitReader(stream, write.Output.Bytes+1), make([]byte, 64<<10))
	closeErr := stream.Close()
	if copyErr != nil {
		return out, copyErr
	}
	if closeErr != nil {
		return out, closeErr
	}
	if info.Bytes != n || n != write.Output.Bytes || hex.EncodeToString(sum.Sum(nil)) != write.Output.SHA256 {
		return out, fault.New("storage_integrity_error")
	}
	current, err := s.Memories.Preparation(ctx, uploadID, owner)
	if err != nil {
		return out, err
	}
	if upload.Digest(current) != upload.Digest(proof) {
		return out, fault.New("state_conflict")
	}
	status, err = s.Imports.admit(ctx, ref.Workflow, "apply")
	if err != nil {
		return out, err
	}
	return s.Repository.PublishImportFile(ctx, write, status)
}
