package postgres

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"memoryplanet/identity/internal/registration"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
)

// RegistrationStore commits each step independently. Remote participant calls
// happen only after the previous root transaction has finished.
type RegistrationStore struct {
	router  *shards.Router
	codec   registration.Engine
	windows []shards.BucketWindow
	cursor  atomic.Uint64
}

func NewRegistrationStore(router *shards.Router, keys security.Keyring) (*RegistrationStore, error) {
	if _, err := NewRoutedLookup(router); err != nil {
		return nil, err
	}
	if _, err := keys.Key(keys.Current); err != nil {
		return nil, err
	}
	windows, err := router.Catalog().Windows(64)
	if err != nil {
		return nil, err
	}
	out := &RegistrationStore{router: router, windows: windows, codec: registration.Engine{Keys: keys, Epoch: router.Catalog().Epoch()}}
	out.cursor.Store(rand.Uint64N(uint64(len(windows))))
	return out, nil
}

func (s *RegistrationStore) Engine() registration.Engine {
	out := s.codec
	out.Repository = s
	return out
}

func (s *RegistrationStore) validate(work registration.Work) error {
	_, err := s.codec.Decode(work)
	return err
}

func (s *RegistrationStore) bucket(ctx context.Context, bucket int, fn func(context.Context, pgx.Tx) error) error {
	err := s.router.WithBucket(ctx, bucket, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error { return fn(ctx, tx) })
	return routingError(err)
}

func (s *RegistrationStore) Start(ctx context.Context, work registration.Work) error {
	if err := s.validate(work); err != nil {
		return err
	}
	b := work.Binding
	return s.bucket(ctx, b.CoordinatorBucket, func(ctx context.Context, tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO app.login_directory(kind,login,owner_id,command_id,state)
  VALUES('email',$1,$2,$3,'RESERVED') ON CONFLICT(kind,login) DO NOTHING`, work.Email, b.Owner, b.ID)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO app.registration_workflows
  (id,owner_id,recovery_epoch,payload_hash,coordinator_bucket,owner_bucket,handle_bucket,email,handle,sealed_payload,payload_key_id)
  VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`, b.ID, b.Owner, b.Epoch, b.Hash, b.CoordinatorBucket, b.OwnerBucket, b.HandleBucket, work.Email, work.Handle, work.Payload, work.KeyID)
		return err
	})
}

const registrationColumns = `id::text,owner_id::text,recovery_epoch::text,payload_hash,
  coordinator_bucket,owner_bucket,handle_bucket,email,handle,sealed_payload,payload_key_id,lease_id::text,decision`

func scanRegistration(row pgx.Row) (registration.Work, error) {
	var work registration.Work
	b := &work.Binding
	err := row.Scan(&b.ID, &b.Owner, &b.Epoch, &b.Hash, &b.CoordinatorBucket, &b.OwnerBucket, &b.HandleBucket, &work.Email, &work.Handle, &work.Payload, &work.KeyID, &work.Lease, &work.Decision)
	return work, err
}

func (s *RegistrationStore) Claim(ctx context.Context) (registration.Work, error) {
	window := s.windows[(s.cursor.Add(1)-1)%uint64(len(s.windows))]
	var id string
	var bucket int
	lead, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	err := s.router.WithShard(lead, window.ShardID, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT head.id::text,head.coordinator_bucket
  FROM runtime.current_buckets('identity',$1,$2,$3,$4) AS active
  CROSS JOIN LATERAL (
    SELECT id,coordinator_bucket,available_at FROM app.registration_workflows
    WHERE coordinator_bucket=active.bucket AND NOT completed AND available_at<=now()
      AND (lease_until IS NULL OR lease_until<now())
    ORDER BY available_at,id LIMIT 1
  ) AS head ORDER BY head.available_at,head.id LIMIT 1`, window.ShardID, s.codec.Epoch, window.Buckets, window.Generations).Scan(&id, &bucket)
	})
	cancel()
	if errors.Is(err, pgx.ErrNoRows) {
		return registration.Work{}, registration.ErrIdle
	}
	if err != nil {
		return registration.Work{}, routingError(err)
	}
	var work registration.Work
	err = s.bucket(ctx, bucket, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		work, err = scanRegistration(tx.QueryRow(ctx, `WITH chosen AS (
    SELECT id FROM app.registration_workflows WHERE id=$1 AND coordinator_bucket=$2 AND NOT completed
      AND available_at<=now() AND (lease_until IS NULL OR lease_until<now()) FOR UPDATE SKIP LOCKED
  ) UPDATE app.registration_workflows AS w SET lease_id=gen_random_uuid(),lease_until=now()+interval '30 seconds',
    available_at=clock_timestamp(),attempts=least(attempts,2147483646)+1
  FROM chosen WHERE w.id=chosen.id RETURNING `+qualifyRegistrationColumns("w"), id, bucket))
		return err
	})
	if errors.Is(err, pgx.ErrNoRows) || fault.Code(err) == "resource_not_found" {
		return registration.Work{}, registration.ErrIdle
	}
	if err != nil {
		return registration.Work{}, err
	}
	return work, nil
}

// Explicit column qualification keeps UPDATE RETURNING independent from the
// similarly named key in its chosen CTE.
func qualifyRegistrationColumns(alias string) string {
	return alias + `.id::text,` + alias + `.owner_id::text,` + alias + `.recovery_epoch::text,` + alias + `.payload_hash,
  ` + alias + `.coordinator_bucket,` + alias + `.owner_bucket,` + alias + `.handle_bucket,` + alias + `.email,` + alias + `.handle,
  ` + alias + `.sealed_payload,` + alias + `.payload_key_id,` + alias + `.lease_id::text,` + alias + `.decision`
}

func (s *RegistrationStore) Decide(ctx context.Context, work registration.Work, decision string) (registration.Work, error) {
	if err := s.validate(work); err != nil {
		return registration.Work{}, err
	}
	if decision != registration.Commit && decision != registration.Abort {
		return registration.Work{}, registration.ErrDecision
	}
	var out registration.Work
	err := s.bucket(ctx, work.Binding.CoordinatorBucket, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		out, err = scanRegistration(tx.QueryRow(ctx, `UPDATE app.registration_workflows SET decision=$3
  WHERE id=$1 AND lease_id=$2 AND lease_until>now() AND NOT completed AND decision='PENDING'
    AND owner_id=$4 AND payload_hash=$5 RETURNING `+registrationColumns, work.Binding.ID, work.Lease, decision, work.Binding.Owner, work.Binding.Hash))
		if errors.Is(err, pgx.ErrNoRows) {
			return registration.ErrLease
		}
		return err
	})
	if err != nil {
		return registration.Work{}, err
	}
	return out, nil
}

func (s *RegistrationStore) Retry(ctx context.Context, work registration.Work) error {
	return s.bucket(ctx, work.Binding.CoordinatorBucket, func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE app.registration_workflows SET lease_id=NULL,lease_until=NULL,
    available_at=now()+interval '2 seconds'
  WHERE id=$1 AND lease_id=$2 AND NOT completed AND owner_id=$3 AND payload_hash=$4`, work.Binding.ID, work.Lease, work.Binding.Owner, work.Binding.Hash)
		return err
	})
}
