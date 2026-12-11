package events

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	wire "memoryplanet/contracts/events"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/database"
	"memoryplanet/platform/telemetry"
)

var ErrConflictingDelivery = errors.New("event ID reused with a different envelope")
var ErrQuarantined = errors.New("event quarantined; explicit replay required")

// Effect must only change local SQL state or enqueue a local job. Network calls
// are deliberately outside the consumer's effect transaction.
type Effect func(context.Context, pgx.Tx, wire.Envelope) error

type transaction func(context.Context, func(context.Context, pgx.Tx) error) error

func Apply(ctx context.Context, pool *pgxpool.Pool, epoch string, event wire.Envelope, effect Effect) error {
	return apply(ctx, epoch, event, effect, func(ctx context.Context, fn func(context.Context, pgx.Tx) error) error {
		return database.InTx(ctx, pool, func(tx pgx.Tx) error { return fn(ctx, tx) })
	})
}

func apply(ctx context.Context, epoch string, event wire.Envelope, effect Effect, within transaction) (result error) {
	if effect == nil {
		return errors.New("event effect required")
	}
	body, err := event.Encode()
	if err != nil {
		return err
	}
	if event.RecoveryEpoch != epoch {
		return errors.New("event recovery epoch mismatch")
	}
	ctx = correlation.With(ctx, event.CorrelationID)
	ctx, span := telemetry.Start(ctx, "")
	completed := false
	defer func() {
		outcome := "applied"
		if result != nil || !completed {
			outcome = "failed"
		}
		if errors.Is(result, ErrQuarantined) {
			outcome = "quarantined"
		}
		telemetry.Default().Events.WithLabelValues("apply", outcome).Inc()
		slog.InfoContext(
			ctx,
			"event delivery completed",
			"event_id",
			event.ID,
			"correlation_id",
			correlation.From(ctx),
			"trace_id",
			span.TraceID,
			"span_id",
			span.ID,
			"outcome",
			outcome,
		)
	}()
	digest := sha256.Sum256(body)
	result = within(ctx, func(ctx context.Context, tx pgx.Tx) error {
		// Concurrent duplicates share one delivery identity. The advisory lock
		// also serializes quarantine and approved replay for that identity.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
			event.Producer+":"+event.ID); err != nil {
			return err
		}
		var previous []byte
		var owner *string
		err := tx.QueryRow(ctx, `
			SELECT envelope_sha256,owner_id::text FROM runtime.inbox WHERE producer = $1 AND event_id = $2
		`, event.Producer, event.ID).Scan(&previous, &owner)
		if err == nil {
			if !bytes.Equal(previous, digest[:]) || (owner != nil && *owner != event.OwnerID) {
				return ErrConflictingDelivery
			}
			if owner == nil {
				_, err = tx.Exec(ctx, `UPDATE runtime.inbox SET owner_id=$3 WHERE producer=$1 AND event_id=$2 AND owner_id IS NULL`, event.Producer, event.ID, event.OwnerID)
				return err
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var replayable bool
		var quarantinedOwner string
		err = tx.QueryRow(ctx, `
			SELECT envelope_sha256, replay_requested_at IS NOT NULL AND resolved_at IS NULL,owner_id::text
			FROM runtime.quarantine WHERE producer = $1 AND event_id = $2
		`, event.Producer, event.ID).Scan(&previous, &replayable, &quarantinedOwner)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if err == nil && (!bytes.Equal(previous, digest[:]) || quarantinedOwner != event.OwnerID) {
			return ErrConflictingDelivery
		}
		if err == nil && !replayable {
			return ErrQuarantined
		}
		if err := effect(ctx, tx, event); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO runtime.inbox(producer, event_id, envelope_sha256,owner_id)
			VALUES($1, $2, $3,$4)
		`, event.Producer, event.ID, digest[:], event.OwnerID); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			UPDATE runtime.quarantine SET resolved_at = clock_timestamp()
			WHERE producer = $1 AND event_id = $2 AND replay_requested_at IS NOT NULL
		`, event.Producer, event.ID)
		return err
	})
	completed = true
	return result
}

// Quarantine is durable before a consumer acknowledges an unprocessable event.
// Reasons are finite codes supplied by the application, never raw error text.
func Quarantine(ctx context.Context, pool *pgxpool.Pool, event wire.Envelope, attempts int, reason string) error {
	return quarantine(ctx, event, attempts, reason, func(ctx context.Context, fn func(context.Context, pgx.Tx) error) error {
		return database.InTx(ctx, pool, func(tx pgx.Tx) error { return fn(ctx, tx) })
	})
}

func quarantine(ctx context.Context, event wire.Envelope, attempts int, reason string, within transaction) error {
	if attempts < 1 ||
		(reason != "unsupported_event" && reason != "effect_failed" && reason != "revision_gap") {
		return errors.New("invalid quarantine metadata")
	}
	body, err := event.Encode()
	if err != nil {
		return err
	}
	digest := sha256.Sum256(body)
	return within(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
			event.Producer+":"+event.ID); err != nil {
			return err
		}
		var previous []byte
		var owner *string
		err := tx.QueryRow(ctx, `SELECT envelope_sha256,owner_id::text FROM runtime.inbox
			WHERE producer = $1 AND event_id = $2`, event.Producer, event.ID).Scan(&previous, &owner)
		if err == nil {
			if !bytes.Equal(previous, digest[:]) || (owner != nil && *owner != event.OwnerID) {
				return ErrConflictingDelivery
			}
			if owner == nil {
				_, err = tx.Exec(ctx, `UPDATE runtime.inbox SET owner_id=$3 WHERE producer=$1 AND event_id=$2 AND owner_id IS NULL`, event.Producer, event.ID, event.OwnerID)
				return err
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		result, err := tx.Exec(ctx, `
			INSERT INTO runtime.quarantine(producer, event_id, envelope, envelope_sha256, reason_code, attempts,owner_id)
			VALUES($1, $2, $3, $4, $5, $6,$7)
			ON CONFLICT (producer, event_id) DO UPDATE
			SET attempts = greatest(runtime.quarantine.attempts, EXCLUDED.attempts)
			WHERE runtime.quarantine.envelope_sha256 = EXCLUDED.envelope_sha256
    AND runtime.quarantine.owner_id=EXCLUDED.owner_id
		`, event.Producer, event.ID, body, digest[:], reason, attempts, event.OwnerID)
		if err != nil {
			return err
		}
		if result.RowsAffected() != 1 {
			return fmt.Errorf("quarantine: %w", ErrConflictingDelivery)
		}
		return nil
	})
}
