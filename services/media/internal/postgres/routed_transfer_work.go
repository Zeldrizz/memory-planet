package postgres

import (
	"context"
	"strings"

	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

func (r *RoutedRepository) Upload(ctx context.Context, owner, id string) (processing.Upload, error) {
	if !upload.ValidID(id) {
		return processing.Upload{}, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, owner, func(ctx context.Context, store *Store) (processing.Upload, error) {
		return store.Upload(ctx, owner, id)
	})
}
func (r *RoutedRepository) UploadInitialized(ctx context.Context, job jobs.Job, storageID string) error {
	if job.Kind != "UPLOAD_INIT" {
		return fault.New("invalid_request")
	}
	return r.withJob(ctx, job, func(ctx context.Context, store *Store) error { return store.UploadInitialized(ctx, job, storageID) })
}
func (r *RoutedRepository) UploadStored(ctx context.Context, job jobs.Job) error {
	if job.Kind != "UPLOAD_COMPLETE" {
		return fault.New("invalid_request")
	}
	return r.withJob(ctx, job, func(ctx context.Context, store *Store) error { return store.UploadStored(ctx, job) })
}
func (r *RoutedRepository) RejectUpload(ctx context.Context, job jobs.Job, code string) error {
	if job.Kind != "UPLOAD_COMPLETE" {
		return fault.New("invalid_request")
	}
	return r.withJob(ctx, job, func(ctx context.Context, store *Store) error { return store.RejectUpload(ctx, job, code) })
}
func (r *RoutedRepository) BeginStorageWrite(ctx context.Context, job jobs.Job, key string) (string, error) {
	if job.Kind != "UPLOAD_INIT" && job.Kind != "UPLOAD_COMPLETE" && !(strings.HasPrefix(job.Kind, "MEDIA_") && mediaJobAggregate(job.Kind) == "asset") {
		return "", fault.New("invalid_request")
	}
	var id string
	err := r.withJob(ctx, job, func(ctx context.Context, store *Store) error {
		var err error
		id, err = store.BeginStorageWrite(ctx, job, key)
		return err
	})
	if err != nil {
		return "", err
	}
	return id, nil
}
func (r *RoutedRepository) FinishStorageWrite(ctx context.Context, owner, id string, settled bool) error {
	if !upload.ValidID(id) {
		return fault.New("invalid_request")
	}
	return r.withOwner(ctx, owner, func(ctx context.Context, store *Store) error {
		return store.FinishStorageWrite(ctx, owner, id, settled)
	})
}

var _ upload.TransferRepository = (*RoutedRepository)(nil)
