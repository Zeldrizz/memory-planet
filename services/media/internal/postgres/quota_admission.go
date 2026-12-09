package postgres

import (
	"context"
	"time"

	"memoryplanet/platform/shards"
)

// Accepted quota work is already bounded by the coordinator. Retry only an
// unstarted SQL root inside its original two-second budget. Public admission
// and unrelated API roots keep their ordinary backpressure behavior.
func (r *RoutedRepository) withQuotaControl(ctx context.Context, fn func(context.Context, *Store) error) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return shards.RetryAdmission(ctx, func(ctx context.Context) error {
		return r.withControl(ctx, fn)
	})
}

// The workflow snapshot and target/actor transaction are separate roots. Never
// retry the whole workflow method: a preceding root may have already committed.
func quotaOwnedResult[T any](ctx context.Context, r *RoutedRepository, owner string, fn func(context.Context, *Store) (T, error)) (T, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var result T
	err := shards.RetryAdmission(ctx, func(ctx context.Context) error {
		var err error
		result, err = ownedResult(ctx, r, owner, fn)
		return err
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return result, nil
}
