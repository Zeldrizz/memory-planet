package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"memoryplanet/identity/internal/provisioning"
)

func (s *RoutedRepository) ClaimProvisioning(ctx context.Context) (provisioning.Work, error) {
	ctx, cancelClaim := context.WithTimeout(ctx, 2*time.Second)
	defer cancelClaim()
	window := s.queueWindows[(s.provisioningCursor.Add(1)-1)%uint64(len(s.queueWindows))]
	var workflow, owner string
	lead, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	err := s.router.WithShard(lead, window.ShardID, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT head.id::text,head.owner_id::text
   FROM runtime.current_buckets('identity',$1,$2,$3,$4) AS active
   CROSS JOIN LATERAL (
    SELECT p.id,p.owner_id,p.available_at FROM app.account_provisioning p JOIN app.users u ON u.id=p.owner_id
    WHERE p.owner_bucket=active.bucket AND p.state='PENDING' AND p.available_at<=now()
     AND (p.lease_until IS NULL OR p.lease_until<now()) AND u.generation=p.generation
     AND u.state IN('ACTIVE','PENDING_VERIFICATION') AND u.blocked_at IS NULL
    ORDER BY p.available_at,p.id LIMIT 1
   ) AS head ORDER BY head.available_at,head.id LIMIT 1`, window.ShardID, s.router.Catalog().Epoch(), window.Buckets, window.Generations).Scan(&workflow, &owner)
	})
	cancel()
	if errors.Is(err, pgx.ErrNoRows) {
		return provisioning.Work{}, provisioning.ErrEmpty
	}
	if err != nil {
		return provisioning.Work{}, routingError(err)
	}
	var out provisioning.Work
	err = s.owned(ctx, owner, func(ctx context.Context, store *Store) error {
		var err error
		out, err = store.claimProvisioning(ctx, owner, workflow)
		return err
	})
	if err != nil {
		return provisioning.Work{}, err
	}
	return out, nil
}

func (s *RoutedRepository) CompleteProvisioningStep(ctx context.Context, work provisioning.Work, participant string) error {
	return s.owned(ctx, work.Command.OwnerID, func(ctx context.Context, store *Store) error {
		return store.CompleteProvisioningStep(ctx, work, participant)
	})
}

func (s *RoutedRepository) RetryProvisioning(ctx context.Context, work provisioning.Work) error {
	return s.owned(ctx, work.Command.OwnerID, func(ctx context.Context, store *Store) error {
		return store.RetryProvisioning(ctx, work)
	})
}

var _ provisioning.Repository = (*RoutedRepository)(nil)
