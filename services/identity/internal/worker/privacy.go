package worker

import (
	"context"
	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/privacysink"
)

type privacyRepository interface {
	JournalEnvelope(context.Context, jobs.Job) ([]byte, error)
	AcknowledgePrivacy(context.Context, jobs.Job, wire.Receipt) error
}

func privacyHandler(store privacyRepository, client privacysink.Client) jobs.Handler {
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
