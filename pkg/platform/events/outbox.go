// Package events implements durable delivery mechanics within each service DB.
package events

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	wire "memoryplanet/contracts/events"
	"memoryplanet/platform/telemetry"
)

// Schema is infrastructure-only DDL. Service migration principals apply it in
// their own database; runtime principals never apply migrations on startup.
//
//go:embed schema.sql
var Schema string

// Append must run in the same transaction as the corresponding domain change.
func Append(ctx context.Context, tx pgx.Tx, event wire.Envelope) error {
	encoded, err := event.Encode()
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO runtime.outbox(event_id, producer, recovery_epoch, subject, envelope)
		VALUES($1, $2, $3, $4, $5)
	`, event.ID, event.Producer, event.RecoveryEpoch, event.Subject(), encoded)
	return err
}

type Publisher interface {
	Publish(context.Context, string, string, []byte) error
}

type Relay struct {
	// Ready must verify the owning database barrier and configured runtime epoch.
	Ready     func(context.Context) error
	Pool      *pgxpool.Pool
	Publisher Publisher
	Producer  string
	Epoch     string
}

type Delivery struct {
	EventID string
	Subject string
	Body    []byte
	Lease   string
}

func (r Relay) claim(ctx context.Context) (Delivery, error) {
	var delivery Delivery
	delivery.Lease = uuid.NewString()
	err := r.Pool.QueryRow(ctx, `
		WITH candidate AS (
			SELECT event_id FROM runtime.outbox
			WHERE producer = $1 AND recovery_epoch = $2
				AND dispatched_at IS NULL AND available_at <= clock_timestamp()
				AND (lease_until IS NULL OR lease_until <= clock_timestamp())
			ORDER BY available_at, created_at, event_id
			FOR UPDATE SKIP LOCKED LIMIT 1
		)
		UPDATE runtime.outbox AS o
		SET lease_token = $3, lease_until = clock_timestamp() + interval '15 seconds',
			attempts = attempts + 1
		FROM candidate WHERE o.event_id = candidate.event_id
		RETURNING o.event_id::text, o.subject, o.envelope
	`, r.Producer, r.Epoch, delivery.Lease).
		Scan(&delivery.EventID, &delivery.Subject, &delivery.Body)
	return delivery, err
}

// Once claims one row without retaining a SQL transaction during network I/O.
// A lost response or expired lease leaves a safe duplicate for the next relay.
func (r Relay) Once(ctx context.Context) (bool, error) {
	if r.Ready == nil {
		return false, errors.New("outbox runtime guard required")
	}
	if err := r.Ready(ctx); err != nil {
		return false, err
	}
	delivery, err := r.claim(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var event wire.Envelope
	if err := json.Unmarshal(delivery.Body, &event); err != nil {
		return true, errors.New("invalid persisted outbox envelope")
	}
	body, err := event.Encode()
	if err != nil || event.Producer != r.Producer || event.RecoveryEpoch != r.Epoch ||
		event.ID != delivery.EventID || event.Subject() != delivery.Subject {
		return true, errors.New("outbox ownership or integrity mismatch")
	}
	// Recheck after claim. SQL is never held while publishing; the backup
	// coordinator must still drain admitted external writers before freezing.
	if err := r.Ready(ctx); err != nil {
		return true, err
	}
	publish, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = r.Publisher.Publish(publish, delivery.Subject, delivery.EventID, body)
	outcome := "acknowledged"
	if err != nil {
		outcome = "failed"
	}
	telemetry.Default().Events.WithLabelValues("publish", outcome).Inc()
	cancel()
	if err != nil {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer stop()
		_, releaseErr := r.Pool.Exec(cleanup, `
			UPDATE runtime.outbox SET lease_token = NULL, lease_until = NULL,
				available_at = clock_timestamp() +
					(make_interval(secs => least(60, least(attempts, 8) * least(attempts, 8))) * (0.5 + random()))
			WHERE event_id = $1 AND lease_token = $2 AND dispatched_at IS NULL
		`, delivery.EventID, delivery.Lease)
		if releaseErr != nil {
			return true, errors.New("event publish failed; retry lease retained")
		}
		return true, errors.New("event publish unavailable; retry scheduled")
	}
	result, err := r.Pool.Exec(ctx, `
		UPDATE runtime.outbox SET dispatched_at = clock_timestamp(),
			lease_token = NULL, lease_until = NULL
		WHERE event_id = $1 AND lease_token = $2
			AND lease_until > clock_timestamp() AND dispatched_at IS NULL
	`, delivery.EventID, delivery.Lease)
	if err != nil {
		return true, err
	}
	if result.RowsAffected() != 1 {
		return true, errors.New("outbox lease lost after publish")
	}
	return true, nil
}
