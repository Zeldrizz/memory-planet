package postgres

import (
	"context"
	"strings"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

func validCodecJob(job jobs.Job) bool {
	return strings.HasPrefix(job.Kind, "MEDIA_") && mediaJobAggregate(job.Kind) == "asset"
}
func (r *RoutedRepository) MediaWork(ctx context.Context, job jobs.Job) (processing.Asset, error) {
	if !validCodecJob(job) {
		return processing.Asset{}, fault.New("invalid_request")
	}
	var result processing.Asset
	err := r.withJob(ctx, job, func(ctx context.Context, store *Store) error {
		var err error
		result, err = store.MediaWork(ctx, job)
		return err
	})
	if err != nil {
		return processing.Asset{}, err
	}
	return result, nil
}
func (r *RoutedRepository) MediaVerified(ctx context.Context, job jobs.Job, mime string, metadata map[string]any) error {
	if !validCodecJob(job) {
		return fault.New("invalid_request")
	}
	return r.withJob(ctx, job, func(ctx context.Context, store *Store) error { return store.MediaVerified(ctx, job, mime, metadata) })
}
func (r *RoutedRepository) ReserveVariants(ctx context.Context, job jobs.Job, variants []processing.Variant) error {
	if !validCodecJob(job) {
		return fault.New("invalid_request")
	}
	return r.withJob(ctx, job, func(ctx context.Context, store *Store) error { return store.ReserveVariants(ctx, job, variants) })
}
func (r *RoutedRepository) PublishMedia(ctx context.Context, job jobs.Job, recipe string, variants []processing.Variant, metadata map[string]any) error {
	if !validCodecJob(job) {
		return fault.New("invalid_request")
	}
	return r.withJob(ctx, job, func(ctx context.Context, store *Store) error {
		return store.PublishMedia(ctx, job, recipe, variants, metadata)
	})
}
func (r *RoutedRepository) FailMedia(ctx context.Context, job jobs.Job, code string, retryable bool) error {
	if !validCodecJob(job) {
		return fault.New("invalid_request")
	}
	return r.withJob(ctx, job, func(ctx context.Context, store *Store) error { return store.FailMedia(ctx, job, code, retryable) })
}
func (r *RoutedRepository) PhysicalResult(ctx context.Context, owner, id string) (wire.Result, error) {
	if !upload.ValidID(id) {
		return wire.Result{}, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, owner, func(ctx context.Context, store *Store) (wire.Result, error) {
		return store.PhysicalResult(ctx, owner, id)
	})
}

var _ processing.WorkerRepository = (*RoutedRepository)(nil)
var _ processing.ResultRepository = (*RoutedRepository)(nil)
