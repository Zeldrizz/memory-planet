package worker

import (
	"context"

	"memoryplanet/memories/internal/attachment"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/servicehttp"
)

func attachmentActionHandler(store *postgres.Store, client servicehttp.RPC) jobs.Handler {
	coordinator := attachment.ActionCoordinator{Repository: store, Media: attachment.HTTPActions{RPC: client}}
	return func(ctx context.Context, job jobs.Job) error {
		return coordinator.Once(ctx, job.AggregateID)
	}
}
