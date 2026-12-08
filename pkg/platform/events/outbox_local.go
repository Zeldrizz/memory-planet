package events

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrEventLease = errors.New("outbox delivery lease no longer current")

type LocalOutbox struct {
	Pool            *pgxpool.Pool
	Check           func(context.Context) error
	Producer, Epoch string
}

func (s LocalOutbox) Ready(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if s.Check == nil {
		return errors.New("outbox runtime guard required")
	}
	if err := s.Check(ctx); err != nil {
		return err
	}
	if s.Pool == nil {
		return errors.New("outbox database required")
	}
	return nil
}

func (s LocalOutbox) Claim(ctx context.Context) (Delivery, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var out Delivery
	out.Lease = uuid.NewString()
	err := s.Pool.QueryRow(ctx, `WITH candidate AS (
  SELECT event_id FROM runtime.outbox WHERE producer=$1 AND recovery_epoch=$2
   AND dispatched_at IS NULL AND available_at<=clock_timestamp()
   AND (lease_until IS NULL OR lease_until<=clock_timestamp())
  ORDER BY available_at,created_at,event_id FOR UPDATE SKIP LOCKED LIMIT 1
 ) UPDATE runtime.outbox o SET lease_token=$3,lease_until=clock_timestamp()+interval '15 seconds',
   attempts=least(attempts,2147483646)+1
 FROM candidate c WHERE o.event_id=c.event_id
 RETURNING o.event_id::text,o.owner_id::text,o.subject,o.envelope`, s.Producer, s.Epoch, out.Lease).
		Scan(&out.EventID, &out.OwnerID, &out.Subject, &out.Body)
	if errors.Is(err, pgx.ErrNoRows) {
		return Delivery{}, ErrNoEvent
	}
	if err != nil {
		return Delivery{}, err
	}
	return out, nil
}

func (s LocalOutbox) Admit(ctx context.Context, d Delivery) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := s.Ready(ctx); err != nil {
		return err
	}
	var valid bool
	err := s.Pool.QueryRow(ctx, `SELECT lease_token=$3 AND lease_until>clock_timestamp() AND dispatched_at IS NULL
  AND producer=$4 AND recovery_epoch=$5 AND subject=$6 AND envelope=$7
  FROM runtime.outbox WHERE event_id=$1 AND owner_id=$2`, d.EventID, d.OwnerID, d.Lease, s.Producer, s.Epoch, d.Subject, d.Body).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return ErrEventLease
	}
	return nil
}

func (s LocalOutbox) Retry(ctx context.Context, d Delivery) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := s.Ready(ctx); err != nil {
		return err
	}
	tag, err := s.Pool.Exec(ctx, `UPDATE runtime.outbox SET lease_token=NULL,lease_until=NULL,
  available_at=clock_timestamp()+
   make_interval(secs=>least(60,least(attempts,8)*least(attempts,8)))*(0.5+random())
  WHERE event_id=$1 AND owner_id=$2 AND lease_token=$3 AND producer=$4 AND recovery_epoch=$5
   AND lease_until>clock_timestamp() AND dispatched_at IS NULL`, d.EventID, d.OwnerID, d.Lease, s.Producer, s.Epoch)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrEventLease
	}
	return nil
}

func (s LocalOutbox) Acknowledge(ctx context.Context, d Delivery) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := s.Ready(ctx); err != nil {
		return err
	}
	tag, err := s.Pool.Exec(ctx, `UPDATE runtime.outbox SET dispatched_at=clock_timestamp(),lease_token=NULL,lease_until=NULL
  WHERE event_id=$1 AND owner_id=$2 AND lease_token=$3 AND producer=$4 AND recovery_epoch=$5
   AND lease_until>clock_timestamp() AND dispatched_at IS NULL`, d.EventID, d.OwnerID, d.Lease, s.Producer, s.Epoch)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrEventLease
	}
	return nil
}

var _ OutboxRepository = LocalOutbox{}
