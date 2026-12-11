package events

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"

	wire "memoryplanet/contracts/events"
)

var ErrUnsupportedEvent = errors.New("event type unsupported by consumer")
var ErrRevisionGap = errors.New("aggregate requires authoritative resynchronization")

type Consumer struct {
	Store  DeliveryStore
	Epoch  string
	Effect Effect
}

// Process acknowledges only after a committed effect or durable quarantine.
// The caller must surface quarantine counts/readiness; ACK does not imply the
// domain operation succeeded. A consumer never runs long media jobs inline.
func (c Consumer) Process(ctx context.Context, message jetstream.Msg) error {
	if c.Store == nil {
		return errors.New("consumer runtime guard required")
	}
	if err := c.Store.Ready(ctx, c.Epoch); err != nil {
		return err
	}
	if c.Effect == nil {
		return errors.New("consumer effect required")
	}
	epoch, err := uuid.Parse(c.Epoch)
	if err != nil || epoch == uuid.Nil || epoch.String() != c.Epoch {
		return errors.New("consumer epoch required")
	}
	metadata, err := message.Metadata()
	if err != nil || metadata == nil {
		return errors.New("event transport metadata invalid")
	}
	var event wire.Envelope
	decoder := json.NewDecoder(bytes.NewReader(message.Data()))
	decoder.DisallowUnknownFields()
	invalid := len(message.Data()) > wire.MaxBytes || len(message.Subject()) > 1024
	if !invalid {
		invalid = decoder.Decode(&event) != nil || decoder.Decode(new(any)) != io.EOF ||
			event.Validate() != nil
	}
	if invalid || event.Subject() != message.Subject() || event.RecoveryEpoch != c.Epoch {
		if err := c.reject(ctx, message, "invalid_envelope"); err != nil {
			return err
		}
		return message.DoubleAck(ctx)
	}
	err = c.Store.Apply(ctx, c.Epoch, event, c.Effect)
	if err == nil || errors.Is(err, ErrQuarantined) {
		return message.DoubleAck(ctx)
	}
	if errors.Is(err, ErrConflictingDelivery) {
		if err := c.reject(ctx, message, "conflicting_delivery"); err != nil {
			return err
		}
		return message.DoubleAck(ctx)
	}
	reason := "effect_failed"
	terminal := false
	if errors.Is(err, ErrUnsupportedEvent) {
		reason = "unsupported_event"
		terminal = true
	}
	if errors.Is(err, ErrRevisionGap) {
		reason = "revision_gap"
		terminal = true
	}
	if !terminal && metadata.NumDelivered < 8 {
		delay := time.Duration(metadata.NumDelivered*metadata.NumDelivered) * time.Second
		if delay < time.Second {
			delay = time.Second
		}
		return message.NakWithDelay(delay)
	}
	attempts := int(min(metadata.NumDelivered, 1000000))
	if attempts < 1 {
		attempts = 1
	}
	if err := c.Store.Quarantine(ctx, event, attempts, reason); err != nil {
		return err
	}
	return message.DoubleAck(ctx)
}

func (c Consumer) reject(ctx context.Context, message jetstream.Msg, reason string) error {
	return c.Store.Reject(ctx, message.Subject(), message.Data(), reason)
}

// RequestReplay leaves the immutable envelope and any committed inbox intact.
// The operator must fetch and resubmit that exact envelope through Apply.
func RequestReplay(ctx context.Context, pool executor, producer, id string) error {
	result, err := pool.Exec(ctx, `UPDATE runtime.quarantine SET replay_requested_at=clock_timestamp()
  WHERE producer=$1 AND event_id=$2 AND resolved_at IS NULL`, producer, id)
	if err != nil {
		return err
	}
	if result.RowsAffected() != 1 {
		return errors.New("unresolved quarantine not found")
	}
	return nil
}
