// Package events implements durable delivery mechanics within each service DB.
package events

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"time"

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

// OwnerSchema adds explicit placement metadata without changing previously
// applied migration bytes. Apply after Schema and before using current writers.
//
//go:embed owner.sql
var OwnerSchema string

// Append must run in the same transaction as the corresponding domain change.
func Append(ctx context.Context, tx pgx.Tx, event wire.Envelope) error {
	encoded, err := event.Encode()
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO runtime.outbox(event_id, producer, recovery_epoch, subject, envelope,owner_id)
		VALUES($1, $2, $3, $4, $5,$6)
	`, event.ID, event.Producer, event.RecoveryEpoch, event.Subject(), encoded, event.OwnerID)
	return err
}

type Publisher interface {
	Publish(context.Context, string, string, []byte) error
}

type OutboxRepository interface {
	Ready(context.Context) error
	Claim(context.Context) (Delivery, error)
	Admit(context.Context, Delivery) error
	Retry(context.Context, Delivery) error
	Acknowledge(context.Context, Delivery) error
}

var ErrNoEvent = errors.New("no outbox event ready")

type Relay struct {
	// Repository is mandatory for physical routing. Pool/Ready select the local
	// adapter; supplying both modes is a configuration error.
	Repository OutboxRepository
	// Ready must verify the owning database barrier and configured runtime epoch.
	Ready     func(context.Context) error
	Pool      *pgxpool.Pool
	Publisher Publisher
	Producer  string
	Epoch     string
}

type Delivery struct {
	OwnerID string
	EventID string
	Subject string
	Body    []byte
	Lease   string
}

func (r Relay) repository() (OutboxRepository, error) {
	if r.Repository != nil {
		if r.Pool != nil || r.Ready != nil {
			return nil, errors.New("ambiguous outbox repository")
		}
		return r.Repository, nil
	}
	if r.Ready == nil {
		return nil, errors.New("outbox runtime guard required")
	}
	return LocalOutbox{Pool: r.Pool, Check: r.Ready, Producer: r.Producer, Epoch: r.Epoch}, nil
}

// Once retains no SQL transaction during network I/O. Only a confirmed broker
// acknowledgement permits marking the exact current delivery lease complete.
func (r Relay) Once(ctx context.Context) (bool, error) {
	repo, err := r.repository()
	if err != nil {
		return false, err
	}
	if err := repo.Ready(ctx); err != nil {
		return false, err
	}
	if r.Publisher == nil {
		return false, errors.New("outbox publisher required")
	}
	delivery, err := repo.Claim(ctx)
	if errors.Is(err, ErrNoEvent) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var event wire.Envelope
	decoder := json.NewDecoder(bytes.NewReader(delivery.Body))
	decoder.DisallowUnknownFields()
	if len(delivery.Body) > wire.MaxBytes || decoder.Decode(&event) != nil {
		return true, errors.New("invalid persisted outbox envelope")
	}
	body, err := event.Encode()
	if err != nil || !bytes.Equal(body, delivery.Body) || event.Producer != r.Producer || event.RecoveryEpoch != r.Epoch ||
		event.ID != delivery.EventID || event.OwnerID != delivery.OwnerID || event.Subject() != delivery.Subject {
		return true, errors.New("outbox ownership or integrity mismatch")
	}
	// The recovery coordinator must drain admitted external writers before
	// freezing; no SQL lock can be retained across the broker call.
	if err := repo.Admit(ctx, delivery); err != nil {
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
		if releaseErr := repo.Retry(cleanup, delivery); releaseErr != nil {
			return true, errors.New("event publish failed; retry lease retained")
		}
		return true, errors.New("event publish unavailable; retry scheduled")
	}
	return true, repo.Acknowledge(ctx, delivery)
}
