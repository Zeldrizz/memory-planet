package events

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	wire "memoryplanet/contracts/events"
	"memoryplanet/platform/shards"
)

// DeliveryStore owns both the inbox and the local domain effect. Ready is a
// process-level preflight; each routed transaction also checks its own primary,
// bucket generation and recovery barrier after validating the envelope.
type DeliveryStore interface {
	Ready(context.Context, string) error
	Apply(context.Context, string, wire.Envelope, Effect) error
	Quarantine(context.Context, wire.Envelope, int, string) error
	Reject(context.Context, string, []byte, string) error
}

type LocalInbox struct {
	Pool  *pgxpool.Pool
	Check func(context.Context) error
}

func (s LocalInbox) Ready(ctx context.Context, _ string) error {
	if s.Check == nil {
		return errors.New("consumer runtime guard required")
	}
	if err := s.Check(ctx); err != nil {
		return err
	}
	if s.Pool == nil {
		return errors.New("consumer database required")
	}
	return nil
}

func (s LocalInbox) Apply(ctx context.Context, epoch string, event wire.Envelope, effect Effect) error {
	return Apply(ctx, s.Pool, epoch, event, effect)
}

func (s LocalInbox) Quarantine(ctx context.Context, event wire.Envelope, attempts int, reason string) error {
	return Quarantine(ctx, s.Pool, event, attempts, reason)
}

func (s LocalInbox) Reject(ctx context.Context, subject string, body []byte, reason string) error {
	rejected, err := rejection(subject, body, reason)
	if err != nil {
		return err
	}
	return rejected.store(ctx, s.Pool)
}

type RoutedInbox struct{ router *shards.Router }

func NewRoutedInbox(router *shards.Router) (*RoutedInbox, error) {
	if router == nil || router.Catalog() == nil {
		return nil, errors.New("consumer shard router required")
	}
	return &RoutedInbox{router: router}, nil
}

func (s *RoutedInbox) Ready(ctx context.Context, epoch string) error {
	if err := s.router.CheckOpen(ctx); err != nil {
		return err
	}
	if epoch != s.router.Catalog().Epoch() {
		return errors.New("consumer and shard catalogue epochs differ")
	}
	return nil
}

func (s *RoutedInbox) Apply(ctx context.Context, epoch string, event wire.Envelope, effect Effect) error {
	if epoch != s.router.Catalog().Epoch() || event.RecoveryEpoch != epoch || event.Validate() != nil {
		return errors.New("routed event lineage or envelope invalid")
	}
	return apply(ctx, epoch, event, effect, s.ownerTransaction(event.OwnerID))
}

func (s *RoutedInbox) Quarantine(ctx context.Context, event wire.Envelope, attempts int, reason string) error {
	if event.RecoveryEpoch != s.router.Catalog().Epoch() || event.Validate() != nil {
		return errors.New("routed quarantine lineage or envelope invalid")
	}
	return quarantine(ctx, event, attempts, reason, s.ownerTransaction(event.OwnerID))
}

func (s *RoutedInbox) ownerTransaction(owner string) transaction {
	return func(ctx context.Context, fn func(context.Context, pgx.Tx) error) error {
		ctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		return s.router.WithOwner(ctx, owner, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
			return fn(ctx, tx)
		})
	}
}

func (s *RoutedInbox) Reject(ctx context.Context, subject string, body []byte, reason string) error {
	rejected, err := rejection(subject, body, reason)
	if err != nil {
		return err
	}
	// An invalid envelope supplies no trustworthy owner. Diagnostic evidence
	// uses the first 12 bits of SHA256(subject || NUL || original bytes).
	// This routing rule never selects a domain-effect transaction.
	bucket := int(rejected.digest[0])<<4 | int(rejected.digest[1])>>4
	return s.router.WithBucket(ctx, bucket, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		return rejected.store(ctx, tx)
	})
}

// RequestReplay is an operator capability scoped to the original owner. It
// never changes the stored envelope or removes a committed inbox identity.
func (s *RoutedInbox) RequestReplay(ctx context.Context, owner, producer, id string) error {
	return s.router.WithOwner(ctx, owner, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		var body, digest []byte
		if err := tx.QueryRow(ctx, `SELECT envelope,envelope_sha256 FROM runtime.quarantine
          WHERE producer=$1 AND event_id=$2 AND owner_id=$3 AND resolved_at IS NULL FOR UPDATE`, producer, id, owner).Scan(&body, &digest); err != nil {
			return err
		}
		var event wire.Envelope
		if len(body) > wire.MaxBytes || json.Unmarshal(body, &event) != nil {
			return errors.New("quarantine envelope invalid")
		}
		canonical, err := event.Encode()
		expected := sha256.Sum256(body)
		if err != nil || !bytes.Equal(canonical, body) || !bytes.Equal(expected[:], digest) ||
			event.OwnerID != owner || event.Producer != producer || event.ID != id || event.RecoveryEpoch != s.router.Catalog().Epoch() {
			return errors.New("quarantine ownership or integrity mismatch")
		}
		return RequestReplay(ctx, tx, producer, id)
	})
}

type executor interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

type rejectedMessage struct {
	subject string
	body    []byte
	reason  string
	digest  [32]byte
}

func rejection(subject string, body []byte, reason string) (rejectedMessage, error) {
	if len(body) > wire.MaxBytes || len(subject) > 1024 {
		return rejectedMessage{}, errors.New("event exceeds transport limits")
	}
	if reason != "invalid_envelope" && reason != "conflicting_delivery" {
		return rejectedMessage{}, errors.New("invalid rejected-message reason")
	}
	hash := sha256.New()
	_, _ = hash.Write([]byte(subject))
	_, _ = hash.Write([]byte{0})
	_, _ = hash.Write(body)
	out := rejectedMessage{subject: subject, body: body, reason: reason}
	copy(out.digest[:], hash.Sum(nil))
	return out, nil
}

func (r rejectedMessage) store(ctx context.Context, db executor) error {
	_, err := db.Exec(ctx, `INSERT INTO runtime.rejected_messages(message_sha256,subject,body,reason_code)
      VALUES($1,$2,$3,$4) ON CONFLICT(message_sha256) DO NOTHING`, r.digest[:], r.subject, r.body, r.reason)
	return err
}
