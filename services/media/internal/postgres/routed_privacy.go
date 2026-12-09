package postgres

import (
	"context"

	audit "memoryplanet/contracts/audit"
	wire "memoryplanet/contracts/privacy"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

func (r *RoutedRepository) JournalEnvelope(ctx context.Context, job jobs.Job) ([]byte, error) {
	if job.Kind != "PRIVACY_JOURNAL" {
		return nil, fault.New("invalid_request")
	}
	return ownedJobResult(ctx, r, job, func(ctx context.Context, store *Store) ([]byte, error) {
		return store.JournalEnvelope(ctx, job)
	})
}

func (r *RoutedRepository) AcknowledgePrivacy(ctx context.Context, job jobs.Job, receipt wire.Receipt) error {
	if job.Kind != "PRIVACY_JOURNAL" || receipt.ID != job.AggregateID {
		return fault.New("invalid_request")
	}
	return r.withJob(ctx, job, func(ctx context.Context, store *Store) error { return store.AcknowledgePrivacy(ctx, job, receipt) })
}

func (r *RoutedRepository) PrivacyOperation(ctx context.Context, owner, id string) (map[string]any, error) {
	if !upload.ValidID(id) {
		return nil, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, owner, func(ctx context.Context, store *Store) (map[string]any, error) {
		return store.PrivacyOperation(ctx, owner, id)
	})
}

func (r *RoutedRepository) AuditWindow(ctx context.Context, owner string, window audit.Window) (audit.Page, error) {
	if !window.Valid() {
		return audit.Page{}, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, owner, func(ctx context.Context, store *Store) (audit.Page, error) {
		return store.AuditWindow(ctx, owner, window)
	})
}
