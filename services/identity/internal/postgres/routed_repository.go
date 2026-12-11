package postgres

import (
	"context"
	"math/rand/v2"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/identity"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/identity/internal/registration"
	"memoryplanet/platform/events"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
)

type RoutedRepository struct {
	*RoutedLookup
	registrations      registration.Engine
	releaseKeys        security.Keyring
	queueWindows       []shards.BucketWindow
	deletionCursor     atomic.Uint64
	provisioningCursor atomic.Uint64
	jobCursors         [32]atomic.Uint64
}

func NewRoutedRepository(router *shards.Router, keys security.Keyring) (*RoutedRepository, error) {
	lookup, err := NewRoutedLookup(router)
	if err != nil {
		return nil, err
	}
	store, err := NewRegistrationStore(router, keys)
	if err != nil {
		return nil, err
	}
	windows, err := router.Catalog().Windows(64)
	if err != nil {
		return nil, err
	}
	out := &RoutedRepository{RoutedLookup: lookup, registrations: store.Engine(), releaseKeys: keys, queueWindows: windows}
	out.deletionCursor.Store(rand.Uint64N(uint64(len(windows))))
	out.provisioningCursor.Store(rand.Uint64N(uint64(len(windows))))
	for i := range out.jobCursors {
		out.jobCursors[i].Store(rand.Uint64N(uint64(len(windows))))
	}
	return out, nil
}

func (s *RoutedRepository) Register(ctx context.Context, input identity.Registration, passwordHash string, challenge identity.EmailChallenge) error {
	return s.registrations.Start(ctx, registration.Payload{Owner: input.ID, Registration: input, PasswordHash: passwordHash, Challenge: challenge})
}

func (s *RoutedRepository) RegistrationOnce(ctx context.Context) (bool, error) {
	return s.registrations.Once(ctx)
}

func (s *RoutedRepository) resolve(ctx context.Context, kind, login string) (string, error) {
	bucket, err := registration.PrincipalBucket(kind, login)
	if err != nil {
		return "", fault.New("resource_not_found")
	}
	var owner string
	err = s.router.WithBucket(ctx, bucket, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		return tx.QueryRow(ctx, `SELECT owner_id::text FROM app.login_directory
  WHERE kind=$1 AND login=$2 AND state='ACTIVE'`, kind, login).Scan(&owner)
	})
	if err != nil {
		return "", routingError(err)
	}
	return owner, nil
}

func (s *RoutedRepository) CredentialByEmail(ctx context.Context, email string) (identity.Credential, error) {
	normalized, err := identity.NormalizeEmail(email)
	if err != nil {
		return identity.Credential{}, fault.New("resource_not_found")
	}
	owner, err := s.resolve(ctx, "email", normalized)
	if err != nil {
		return identity.Credential{}, err
	}
	out, err := s.CredentialByID(ctx, owner)
	if err != nil {
		return identity.Credential{}, err
	}
	if out.User.ID != owner || out.User.Email != normalized {
		return identity.Credential{}, fault.New("resource_not_found")
	}
	return out, nil
}

func (s *RoutedRepository) LookupHandle(ctx context.Context, handle string) (wire.ProfileCard, error) {
	if !identity.ValidHandle(handle) {
		return wire.ProfileCard{}, fault.New("resource_not_found")
	}
	owner, err := s.resolve(ctx, "handle", handle)
	if err != nil {
		return wire.ProfileCard{}, err
	}
	var out wire.ProfileCard
	err = s.owned(ctx, owner, func(ctx context.Context, store *Store) error {
		var err error
		out, err = store.LookupHandle(ctx, handle)
		return err
	})
	if err != nil {
		return wire.ProfileCard{}, err
	}
	if out.ID != owner || out.Handle != handle {
		return wire.ProfileCard{}, fault.New("resource_not_found")
	}
	return out, nil
}

var _ identity.Repository = (*RoutedRepository)(nil)

func (s *RoutedRepository) RecoveryEpoch() string { return s.router.Catalog().Epoch() }

func (s *RoutedRepository) OutboxRepository() (events.OutboxRepository, error) {
	return events.NewRoutedOutbox(s.router)
}
