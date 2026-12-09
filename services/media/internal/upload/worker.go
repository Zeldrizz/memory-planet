package upload

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"time"

	wire "memoryplanet/contracts/archives"

	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/storagewrite"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

type TransferRepository interface {
	storagewrite.Repository
	Upload(context.Context, string, string) (processing.Upload, error)
	UploadInitialized(context.Context, jobs.Job, string) error
	UploadStored(context.Context, jobs.Job) error
	RejectUpload(context.Context, jobs.Job, string) error
}
type ArchiveAuthority interface {
	Proof(context.Context, string, string) (wire.Proof, error)
}
type Worker struct {
	Archives   ArchiveAuthority
	Repository TransferRepository
	Blobs      blob.Store
	Identity   Identity
	Memories   Memories
}

func (w Worker) Handlers() map[string]jobs.Handler {
	return map[string]jobs.Handler{"UPLOAD_INIT": w.initialize, "UPLOAD_COMPLETE": w.complete}
}
func (w Worker) current(ctx context.Context, job jobs.Job) (processing.Upload, error) {
	if job.AggregateType == "archive_upload" {
		item, err := w.Repository.Upload(ctx, job.OwnerID, job.AggregateID)
		if err != nil {
			return item, err
		}
		if item.Archive == nil || w.Archives == nil {
			return item, fault.New("state_conflict")
		}
		proof, err := w.Archives.Proof(ctx, item.ImportID, job.OwnerID)
		if err != nil {
			return item, err
		}
		currentPhase := proof.State == "UPLOADING" ||
			(item.State == "STORED" && (proof.State == "VALIDATING" || proof.State == "READY_TO_APPLY" || proof.State == "APPLYING" || proof.State == "COMPLETED" || proof.State == "PARTIAL"))
		if proof.Workflow != *item.Archive || proof.Closed || !currentPhase ||
			!proof.ExpiresAt.After(time.Now()) {
			return item, fault.New("state_conflict")
		}
		status, err := w.Identity.Status(ctx, job.OwnerID)
		if err != nil {
			return item, err
		}
		if !Active(status, job.OwnerID) || status.Generation != proof.OwnerGeneration {
			return item, fault.New("state_conflict")
		}
		return item, nil
	}
	proof, err := w.Memories.Preparation(ctx, job.AggregateID, job.OwnerID)
	if err != nil {
		return processing.Upload{}, err
	}
	if proof.Fence.OwnerID != job.OwnerID {
		return processing.Upload{}, fault.New("operation_not_allowed")
	}
	status, err := w.Identity.Status(ctx, job.OwnerID)
	if err != nil {
		return processing.Upload{}, err
	}
	if status.ID != job.OwnerID || status.State != "ACTIVE" || !status.Provisioned ||
		status.Generation != proof.Fence.OwnerGeneration {
		return processing.Upload{}, fault.New("state_conflict")
	}
	return w.Repository.Upload(ctx, job.OwnerID, job.AggregateID)
}
func (w Worker) initialize(ctx context.Context, job jobs.Job) error {
	item, err := w.current(ctx, job)
	if err != nil {
		return err
	}
	if item.State == "UPLOADING" || item.State == "FINALIZING" || item.State == "STORED" {
		return nil
	}
	if item.State != "INITIALIZING" {
		return jobs.PermanentError{Code: "upload_cancelled"}
	}
	pending, err := w.Blobs.Multiparts(ctx, item.Key)
	if err != nil {
		return err
	}
	id := ""
	for _, part := range pending {
		if part.Key != item.Key {
			continue
		}
		if id == "" {
			id = part.ID
		} else if err = w.Blobs.Abort(ctx, item.Key, part.ID); err != nil {
			return err
		}
	}
	if id == "" {
		err = (storagewrite.Writer{Repository: w.Repository}).Do(
			ctx,
			job,
			item.Key,
			func(writeContext context.Context) error {
				var createErr error
				id, createErr = w.Blobs.CreateMultipart(writeContext, item.Key, "application/octet-stream")
				return createErr
			},
		)
		if err != nil {
			return err
		}
	}
	return w.Repository.UploadInitialized(ctx, job, id)
}
func (w Worker) complete(ctx context.Context, job jobs.Job) error {
	item, err := w.current(ctx, job)
	if err != nil {
		return err
	}
	if item.State == "STORED" {
		return nil
	}
	if item.State != "FINALIZING" {
		return jobs.PermanentError{Code: "upload_cancelled"}
	}
	info, err := w.Blobs.Head(ctx, item.Key)
	if fault.Code(err) == "resource_not_found" {
		parts, listErr := w.Blobs.ListParts(ctx, item.Key, item.StorageID)
		if listErr != nil {
			return listErr
		}
		if len(parts) != len(item.Parts) {
			return w.Repository.RejectUpload(ctx, job, "multipart_manifest_mismatch")
		}
		for i, part := range parts {
			expected := item.Parts[i]
			if part.Number != expected.Number || part.Bytes != expected.Bytes || part.ETag != expected.ETag {
				return w.Repository.RejectUpload(ctx, job, "multipart_manifest_mismatch")
			}
		}
		if err = (storagewrite.Writer{Repository: w.Repository}).Do(
			ctx,
			job,
			item.Key,
			func(writeContext context.Context) error {
				return w.Blobs.Complete(writeContext, item.Key, item.StorageID, item.Parts)
			},
		); err != nil {
			return err
		}
		info, err = w.Blobs.Head(ctx, item.Key)
	}
	if err != nil {
		return err
	}
	if info.Bytes != item.Bytes {
		return w.Repository.RejectUpload(ctx, job, "uploaded_size_mismatch")
	}
	if item.Purpose == "IMPORT" {
		stream, actual, err := w.Blobs.Read(ctx, item.Key, "")
		if err != nil {
			return err
		}
		sum := sha256.New()
		n, copyErr := io.CopyBuffer(sum, io.LimitReader(stream, item.Bytes+1), make([]byte, 64<<10))
		closeErr := stream.Close()
		if copyErr != nil {
			return copyErr
		}
		if closeErr != nil {
			return closeErr
		}
		if n != item.Bytes || actual.Bytes != n || hex.EncodeToString(sum.Sum(nil)) != item.SHA256 {
			return w.Repository.RejectUpload(ctx, job, "uploaded_checksum_mismatch")
		}
		if _, err = w.current(ctx, job); err != nil {
			return err
		}
	}
	return w.Repository.UploadStored(ctx, job)
}
