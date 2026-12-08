package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	command "memoryplanet/contracts/command"
	wire "memoryplanet/contracts/identity"
	"memoryplanet/identity/internal/deletion"
	"memoryplanet/identity/internal/identity"
	security "memoryplanet/platform/securetoken"
)

func (s *RoutedRepository) DeleteAccount(ctx context.Context, session identity.Session, c command.Metadata, version, authVersion int64, keys security.Keyring) (command.Mutation, error) {
	var out command.Mutation
	err := s.owned(ctx, session.User.ID, func(ctx context.Context, store *Store) error {
		var err error
		out, err = store.DeleteAccount(ctx, session, c, version, authVersion, keys)
		return err
	})
	if err != nil {
		return command.Mutation{}, err
	}
	return out, nil
}

func (s *RoutedRepository) ClaimDeletion(ctx context.Context) (deletion.Work, error) {
	window := s.deletionWindows[(s.deletionCursor.Add(1)-1)%uint64(len(s.deletionWindows))]
	var workflow, owner string
	lead, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	err := s.router.WithShard(lead, window.ShardID, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT head.id::text,head.owner_id::text
   FROM runtime.current_buckets('identity',$1,$2,$3,$4) AS active
   CROSS JOIN LATERAL (
    SELECT id,owner_id,available_at FROM app.account_deletions
    WHERE owner_bucket=active.bucket AND state='PENDING' AND recovery_epoch=$2 AND available_at<=now()
     AND (lease_until IS NULL OR lease_until<now()) ORDER BY available_at,id LIMIT 1
   ) AS head ORDER BY head.available_at,head.id LIMIT 1`, window.ShardID, s.router.Catalog().Epoch(), window.Buckets, window.Generations).Scan(&workflow, &owner)
	})
	cancel()
	if errors.Is(err, pgx.ErrNoRows) {
		return deletion.Work{}, deletion.ErrEmpty
	}
	if err != nil {
		return deletion.Work{}, routingError(err)
	}
	var out deletion.Work
	err = s.owned(ctx, owner, func(ctx context.Context, store *Store) error {
		var err error
		out, err = store.claimDeletion(ctx, owner, workflow)
		return err
	})
	if err != nil {
		return deletion.Work{}, err
	}
	return out, nil
}

func (s *RoutedRepository) RecordDeletionReceipt(ctx context.Context, work deletion.Work, receipt wire.DeleteReceipt) error {
	return s.owned(ctx, work.Command.OwnerID, func(ctx context.Context, store *Store) error {
		return store.RecordDeletionReceipt(ctx, work, receipt)
	})
}

func (s *RoutedRepository) RetryDeletion(ctx context.Context, work deletion.Work) error {
	return s.owned(ctx, work.Command.OwnerID, func(ctx context.Context, store *Store) error {
		return store.RetryDeletion(ctx, work)
	})
}

func (s *RoutedRepository) PrivacyOperation(ctx context.Context, owner, id string) (map[string]any, error) {
	var out map[string]any
	err := s.owned(ctx, owner, func(ctx context.Context, store *Store) error {
		var err error
		out, err = store.PrivacyOperation(ctx, owner, id)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *RoutedRepository) FinalizeDeletion(ctx context.Context, work deletion.Work) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	record, ready, err := s.prepareLoginRelease(ctx, work)
	if err != nil || !ready {
		return false, err
	}
	if !record.EmailDone || !record.HandleDone {
		principals, err := s.decodeRelease(record)
		if err != nil {
			return false, err
		}
		proof, err := s.signRelease(record)
		if err != nil {
			return false, err
		}
		if !record.EmailDone {
			if err := s.releaseEmail(ctx, principals, proof); err != nil {
				return false, err
			}
			if err := s.acknowledgeRelease(ctx, work, record, true); err != nil {
				return false, err
			}
		}
		if !record.HandleDone {
			if err := s.releaseHandle(ctx, principals, proof); err != nil {
				return false, err
			}
			if err := s.acknowledgeRelease(ctx, work, record, false); err != nil {
				return false, err
			}
		}
	}
	complete := false
	err = s.owned(ctx, work.Command.OwnerID, func(ctx context.Context, store *Store) error {
		var err error
		complete, err = store.FinalizeDeletion(ctx, work)
		return err
	})
	if err != nil {
		return false, err
	}
	return complete, nil
}

// Known-owner lookup avoids broadcasting an opaque workflow UUID to every
// Identity database. The selected row must still agree with the owner hint.
func (s *RoutedRepository) DeletionProofFor(ctx context.Context, owner, id string) (wire.DeleteProof, error) {
	var out wire.DeleteProof
	err := s.owned(ctx, owner, func(ctx context.Context, store *Store) error {
		var err error
		out, err = store.DeletionProofFor(ctx, owner, id)
		return err
	})
	if err != nil {
		return wire.DeleteProof{}, err
	}
	return out, nil
}

var _ deletion.Repository = (*RoutedRepository)(nil)
