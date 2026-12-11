package postgres

import (
	"context"
	"strings"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

func (r *RoutedJobs) JournalEnvelope(ctx context.Context, job jobs.Job) ([]byte, error) {
	if job.Kind != "PRIVACY_JOURNAL" {
		return nil, fault.New("invalid_request")
	}
	var raw []byte
	err := r.withJob(ctx, job, func(ctx context.Context, store *Store) error {
		var err error
		raw, err = store.JournalEnvelope(ctx, job)
		if err != nil {
			return err
		}
		var envelope wire.Envelope
		if decodeOwnerJSON(raw, &envelope) != nil || envelope.Validate() != nil || envelope.ID != job.AggregateID || envelope.SchemaVersion != 2 || envelope.Producer != "memories" {
			return fault.New("dependency_unavailable")
		}
		// Match the exact retained bytes, not a JSON re-encoding with another hash.
		var hash string
		if err = store.Pool.QueryRow(ctx, `SELECT envelope_hash FROM app.privacy_intents WHERE id=$1 AND owner_id=$2 FOR SHARE`, job.AggregateID, job.OwnerID).Scan(&hash); err != nil {
			return err
		}
		if hash != wire.HexHash(raw) {
			return fault.New("dependency_unavailable")
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return raw, nil
}

func (r *RoutedJobs) AcknowledgePrivacy(ctx context.Context, job jobs.Job, receipt wire.Receipt) error {
	if job.Kind != "PRIVACY_JOURNAL" || receipt.ID != job.AggregateID || len(receipt.Reference) != 64 || strings.Trim(receipt.Reference, "0123456789abcdef") != "" {
		return fault.New("invalid_request")
	}
	return r.withJob(ctx, job, func(ctx context.Context, store *Store) error {
		return store.acknowledgePrivacy(ctx, job, receipt, true)
	})
}
