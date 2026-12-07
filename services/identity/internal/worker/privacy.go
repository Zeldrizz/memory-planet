package worker

import (
	"context"
	"memoryplanet/identity/internal/postgres"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/privacysink"
)

func privacyHandler(store *postgres.Store, client privacysink.Client) jobs.Handler {
	return func(ctx context.Context, job jobs.Job) error {
		envelope, err := store.JournalEnvelope(ctx, job)
		if err != nil {
			return err
		}
		receipt, err := client.Append(ctx, envelope)
		if err != nil {
			return err
		}
		return store.AcknowledgePrivacy(ctx, job, receipt)
	}
}
