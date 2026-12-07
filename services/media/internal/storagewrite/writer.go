// Package storagewrite records physical writes before performing external I/O.
package storagewrite

import (
	"context"
	"time"

	"memoryplanet/platform/jobs"
)

type Repository interface {
	BeginStorageWrite(context.Context, jobs.Job, string) (string, error)
	FinishStorageWrite(context.Context, string, string, bool) error
}
type Writer struct{ Repository Repository }

// A failed/unknown request retains its quarantine horizon. Cancellation cannot
// discard evidence of an S3 operation which may still be completing remotely.
func (w Writer) Do(ctx context.Context, job jobs.Job, key string, fn func(context.Context) error) error {
	bounded, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	id, err := w.Repository.BeginStorageWrite(bounded, job, key)
	if err != nil {
		return err
	}
	writeErr := fn(bounded)
	cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer stop()
	err = w.Repository.FinishStorageWrite(cleanup, job.OwnerID, id, writeErr == nil)
	if writeErr != nil {
		return writeErr
	}
	return err
}
