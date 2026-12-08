package postgres

import (
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

// RoutedLookup owns the authentication/directory read path. Registration and
// global login reservations have a separate, durable cross-shard workflow.
type RoutedLookup struct{ router *shards.Router }

func NewRoutedLookup(router *shards.Router) (*RoutedLookup, error) {
	if router == nil || router.Catalog() == nil || router.Catalog().Service() != "identity" {
		return nil, errors.New("Identity router required")
	}
	return &RoutedLookup{router: router}, nil
}

func routingError(err error) error {
	if errors.Is(err, shards.ErrBusy) || errors.Is(err, shards.ErrRouteUnavailable) {
		return fault.Wrap("dependency_unavailable", err)
	}
	return Translate(err)
}

func (s *RoutedLookup) owned(ctx context.Context, owner string, fn func(context.Context, *Store) error) error {
	return routingError(s.router.WithOwner(ctx, owner, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		return fn(ctx, &Store{Pool: tx, Epoch: s.router.Catalog().Epoch()})
	}))
}

func (s *RoutedLookup) CredentialByID(ctx context.Context, id string) (identity.Credential, error) {
	var out identity.Credential
	err := s.owned(ctx, id, func(ctx context.Context, store *Store) error {
		var err error
		out, err = store.CredentialByID(ctx, id)
		return err
	})
	if err != nil {
		return identity.Credential{}, err
	}
	return out, nil
}

// The locator is addressed by purpose and a digest of the complete old token.
// A lookup that finds no row is final; there is never a fallback shard scan.
func legacyBucket(key identity.TokenLookup) int {
	input := append([]byte(key.Purpose+"\x00"), key.Hash...)
	digest := sha256.Sum256(input)
	return int(digest[0])<<4 | int(digest[1])>>4
}

func (s *RoutedLookup) token(ctx context.Context, key identity.TokenLookup, purpose string, fn func(context.Context, *Store) (string, error)) error {
	if !key.Valid(purpose) {
		return fault.New("invalid_token")
	}
	if key.Legacy {
		var owner string
		err := s.router.WithBucket(ctx, legacyBucket(key), func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
			return tx.QueryRow(ctx, `SELECT owner_id::text FROM app.legacy_token_locators WHERE purpose=$1 AND token_hash=$2`, key.Purpose, key.Hash).Scan(&owner)
		})
		if err != nil {
			return routingError(err)
		}
		return s.owned(ctx, owner, func(ctx context.Context, store *Store) error {
			actual, err := fn(ctx, store)
			if err == nil && actual != owner {
				return fault.New("invalid_token")
			}
			return err
		})
	}
	return routingError(s.router.WithBucket(ctx, key.Bucket, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		actual, err := fn(ctx, &Store{Pool: tx, Epoch: s.router.Catalog().Epoch()})
		if err != nil {
			return err
		}
		bucket, err := shards.OwnerBucket(actual)
		if err != nil || bucket != key.Bucket {
			return fault.New("invalid_token")
		}
		return nil
	}))
}

func (s *RoutedLookup) FindSession(ctx context.Context, key identity.TokenLookup) (identity.Session, error) {
	var out identity.Session
	var lastSeen time.Time
	err := s.token(ctx, key, identity.SessionPurpose, func(ctx context.Context, store *Store) (string, error) {
		var err error
		out, lastSeen, err = store.readSession(ctx, key)
		return out.User.ID, err
	})
	if err != nil {
		return identity.Session{}, err
	}
	if time.Since(lastSeen) > 5*time.Minute {
		touch, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		_ = s.owned(touch, out.User.ID, func(ctx context.Context, store *Store) error { return store.touchSession(ctx, out.ID) })
		cancel()
	}
	return out, nil
}

func (s *RoutedLookup) ChallengeCredential(ctx context.Context, key identity.TokenLookup, purpose string) (identity.Credential, error) {
	var out identity.Credential
	err := s.token(ctx, key, purpose, func(ctx context.Context, store *Store) (string, error) {
		var err error
		out, err = store.ChallengeCredential(ctx, key, purpose)
		return out.User.ID, err
	})
	if err != nil {
		return identity.Credential{}, err
	}
	return out, nil
}

func (s *RoutedLookup) SessionActive(ctx context.Context, status wire.SessionStatus) error {
	return s.owned(ctx, status.UserID, func(ctx context.Context, store *Store) error { return store.SessionActive(ctx, status) })
}

func readGroups[T any](ctx context.Context, s *RoutedLookup, ids []string, query func(context.Context, *Store, []string) ([]T, error), id func(T) string) ([]T, error) {
	if len(ids) == 0 || len(ids) > 200 {
		return nil, fault.New("invalid_request")
	}
	groups, err := s.router.Catalog().Groups(ids)
	if err != nil {
		return nil, fault.New("invalid_request")
	}
	pieces := make([][]T, len(groups))
	work, workCtx := errgroup.WithContext(ctx)
	work.SetLimit(32)
	for i, group := range groups {
		work.Go(func() error {
			return s.router.WithOwners(workCtx, group.Owners, func(ctx context.Context, tx pgx.Tx) error {
				var err error
				pieces[i], err = query(ctx, &Store{Pool: tx, Epoch: s.router.Catalog().Epoch()}, group.Owners)
				return err
			})
		})
	}
	if err := work.Wait(); err != nil {
		return nil, routingError(err)
	}
	out := []T{}
	for _, piece := range pieces {
		out = append(out, piece...)
	}
	slices.SortFunc(out, func(a, b T) int { return strings.Compare(id(a), id(b)) })
	return out, nil
}

func (s *RoutedLookup) AccountStatusBatch(ctx context.Context, ids []string) (wire.StatusBatch, error) {
	items, err := readGroups(ctx, s, ids, func(ctx context.Context, store *Store, owners []string) ([]wire.AccountStatus, error) {
		out, err := store.AccountStatusBatch(ctx, owners)
		return out.Items, err
	}, func(item wire.AccountStatus) string { return item.ID })
	if err != nil {
		return wire.StatusBatch{}, err
	}
	return wire.StatusBatch{Items: items}, nil
}

func (s *RoutedLookup) ProfilesBatch(ctx context.Context, ids []string) (wire.ProfileBatch, error) {
	items, err := readGroups(ctx, s, ids, func(ctx context.Context, store *Store, owners []string) ([]wire.ProfileCard, error) {
		out, err := store.ProfilesBatch(ctx, owners)
		return out.Items, err
	}, func(item wire.ProfileCard) string { return item.ID })
	if err != nil {
		return wire.ProfileBatch{}, err
	}
	return wire.ProfileBatch{Items: items}, nil
}

func (s *RoutedLookup) AccountStatus(ctx context.Context, id string) (wire.AccountStatus, error) {
	out, err := s.AccountStatusBatch(ctx, []string{id})
	if err != nil {
		return wire.AccountStatus{}, err
	}
	if len(out.Items) != 1 {
		return wire.AccountStatus{}, fault.New("resource_not_found")
	}
	return out.Items[0], nil
}
