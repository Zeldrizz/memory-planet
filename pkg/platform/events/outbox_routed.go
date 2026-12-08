package events

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"memoryplanet/platform/shards"
)

type RoutedOutbox struct {
	router  *shards.Router
	windows []shards.BucketWindow
	cursor  atomic.Uint64
}

func NewRoutedOutbox(router *shards.Router) (*RoutedOutbox, error) {
	if router == nil || router.Catalog() == nil {
		return nil, errors.New("outbox shard router required")
	}
	windows, err := router.Catalog().Windows(64)
	if err != nil {
		return nil, err
	}
	out := &RoutedOutbox{router: router, windows: windows}
	out.cursor.Store(rand.Uint64N(uint64(len(windows))))
	return out, nil
}

func (s *RoutedOutbox) Ready(ctx context.Context) error { return s.router.CheckOpen(ctx) }

func (s *RoutedOutbox) Claim(ctx context.Context) (Delivery, error) {
	ctx, cancelClaim := context.WithTimeout(ctx, 2*time.Second)
	defer cancelClaim()
	window := s.windows[(s.cursor.Add(1)-1)%uint64(len(s.windows))]
	var id, owner string
	lead, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	err := s.router.WithShard(lead, window.ShardID, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT head.event_id::text,head.owner_id::text
   FROM runtime.current_buckets($1,$2,$3,$4,$5) AS active
   CROSS JOIN LATERAL (
    SELECT event_id,owner_id,available_at,created_at FROM runtime.outbox
    WHERE owner_bucket=active.bucket AND producer=$1 AND recovery_epoch=$3
     AND dispatched_at IS NULL AND available_at<=now() AND (lease_until IS NULL OR lease_until<=now())
    ORDER BY available_at,created_at,event_id LIMIT 1
   ) AS head ORDER BY head.available_at,head.created_at,head.event_id LIMIT 1`,
			s.router.Catalog().Service(), window.ShardID, s.router.Catalog().Epoch(), window.Buckets, window.Generations).Scan(&id, &owner)
	})
	cancel()
	if errors.Is(err, pgx.ErrNoRows) {
		return Delivery{}, ErrNoEvent
	}
	if err != nil {
		return Delivery{}, err
	}
	out := Delivery{Lease: uuid.NewString()}
	err = s.router.WithOwner(ctx, owner, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		return tx.QueryRow(ctx, `WITH candidate AS (
   SELECT event_id FROM runtime.outbox WHERE event_id=$1 AND owner_id=$2 AND producer=$3 AND recovery_epoch=$4
    AND dispatched_at IS NULL AND available_at<=now() AND (lease_until IS NULL OR lease_until<=now())
    FOR UPDATE SKIP LOCKED
  ) UPDATE runtime.outbox o SET lease_token=$5,lease_until=clock_timestamp()+interval '15 seconds',
    attempts=least(attempts,2147483646)+1
  FROM candidate c WHERE o.event_id=c.event_id
  RETURNING o.event_id::text,o.owner_id::text,o.subject,o.envelope`, id, owner, s.router.Catalog().Service(), s.router.Catalog().Epoch(), out.Lease).
			Scan(&out.EventID, &out.OwnerID, &out.Subject, &out.Body)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return Delivery{}, ErrNoEvent
	}
	if err != nil {
		return Delivery{}, err
	}
	return out, nil
}

func (s *RoutedOutbox) Admit(ctx context.Context, d Delivery) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return s.router.WithOwner(ctx, d.OwnerID, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		var valid bool
		err := tx.QueryRow(ctx, `SELECT lease_token=$3 AND lease_until>clock_timestamp() AND dispatched_at IS NULL
   AND producer=$4 AND recovery_epoch=$5 AND subject=$6 AND envelope=$7
   FROM runtime.outbox WHERE event_id=$1 AND owner_id=$2 FOR UPDATE`, d.EventID, d.OwnerID, d.Lease,
			s.router.Catalog().Service(), s.router.Catalog().Epoch(), d.Subject, d.Body).Scan(&valid)
		if err != nil {
			return err
		}
		if !valid {
			return ErrEventLease
		}
		return nil
	})
}

func (s *RoutedOutbox) update(ctx context.Context, d Delivery, acknowledged bool) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return s.router.WithOwner(ctx, d.OwnerID, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		tag, err := tx.Exec(ctx, `UPDATE runtime.outbox SET
   dispatched_at=CASE WHEN $6 THEN clock_timestamp() ELSE dispatched_at END,
   available_at=CASE WHEN $6 THEN available_at ELSE clock_timestamp()+
    make_interval(secs=>least(60,least(attempts,8)*least(attempts,8)))*(0.5+random()) END,
   lease_token=NULL,lease_until=NULL
   WHERE event_id=$1 AND owner_id=$2 AND lease_token=$3 AND producer=$4 AND recovery_epoch=$5
    AND lease_until>clock_timestamp() AND dispatched_at IS NULL`, d.EventID, d.OwnerID, d.Lease,
			s.router.Catalog().Service(), s.router.Catalog().Epoch(), acknowledged)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return ErrEventLease
		}
		return nil
	})
}

func (s *RoutedOutbox) Retry(ctx context.Context, d Delivery) error { return s.update(ctx, d, false) }
func (s *RoutedOutbox) Acknowledge(ctx context.Context, d Delivery) error {
	return s.update(ctx, d, true)
}

var _ OutboxRepository = (*RoutedOutbox)(nil)
