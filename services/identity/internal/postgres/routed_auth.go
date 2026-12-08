package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	auditwire "memoryplanet/contracts/audit"
	command "memoryplanet/contracts/command"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

func (s *RoutedLookup) VerifyEmail(ctx context.Context, hash []byte, user string, version int64) error {
	return s.owned(ctx, user, func(ctx context.Context, store *Store) error { return store.VerifyEmail(ctx, hash, user, version) })
}

func (s *RoutedLookup) AddChallenge(ctx context.Context, user string, version int64, challenge identity.EmailChallenge) error {
	return s.owned(ctx, user, func(ctx context.Context, store *Store) error {
		return store.AddChallenge(ctx, user, version, challenge)
	})
}

func (s *RoutedLookup) ResetPassword(ctx context.Context, key identity.TokenLookup, passwordHash string) error {
	credential, err := s.ChallengeCredential(ctx, key, identity.ResetPurpose)
	if err != nil {
		return err
	}
	owner := credential.User.ID
	return s.owned(ctx, owner, func(ctx context.Context, store *Store) error {
		return store.resetPassword(ctx, key, passwordHash, owner)
	})
}

func (s *RoutedLookup) CreateSession(ctx context.Context, user string, version int64, hash []byte, keyID string) (identity.Session, error) {
	var out identity.Session
	err := s.owned(ctx, user, func(ctx context.Context, store *Store) error {
		var err error
		out, err = store.CreateSession(ctx, user, version, hash, keyID)
		return err
	})
	if err != nil {
		return identity.Session{}, err
	}
	return out, nil
}

func (s *RoutedLookup) RevokeSession(ctx context.Context, user, session string) error {
	return s.owned(ctx, user, func(ctx context.Context, store *Store) error { return store.RevokeSession(ctx, user, session) })
}

func (s *RoutedLookup) RevokeAllSessions(ctx context.Context, user string) error {
	return s.owned(ctx, user, func(ctx context.Context, store *Store) error { return store.RevokeAllSessions(ctx, user) })
}

func (s *RoutedLookup) Sessions(ctx context.Context, user, current string) ([]identity.SessionInfo, error) {
	var out []identity.SessionInfo
	err := s.owned(ctx, user, func(ctx context.Context, store *Store) error {
		var err error
		out, err = store.Sessions(ctx, user, current)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *RoutedLookup) ChangePassword(ctx context.Context, user string, version int64, hash string) error {
	return s.owned(ctx, user, func(ctx context.Context, store *Store) error { return store.ChangePassword(ctx, user, version, hash) })
}

// Limits are not owned by an account: IP/login keys exist before login. Their
// existing SHA-256 digest selects one technical bucket, with the same primary
// and recovery guards and no alternate target after an error.
func (s *RoutedLookup) HitRateLimit(ctx context.Context, key []byte, window time.Duration, maximum int) (bool, error) {
	if len(key) != 32 || window <= 0 || window > 24*time.Hour || maximum < 1 || maximum > 1000000 {
		return false, fault.New("invalid_request")
	}
	bucket := int(key[0])<<4 | int(key[1])>>4
	var allowed bool
	err := s.router.WithBucket(ctx, bucket, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		var err error
		allowed, err = (&Store{Pool: tx, Epoch: s.router.Catalog().Epoch()}).HitRateLimit(ctx, key, window, maximum)
		return err
	})
	if err != nil {
		return false, routingError(err)
	}
	return allowed, nil
}

func (s *RoutedLookup) Profile(ctx context.Context, actor string) (identity.User, error) {
	var out identity.User
	err := s.owned(ctx, actor, func(ctx context.Context, store *Store) error {
		var err error
		out, err = store.Profile(ctx, actor)
		return err
	})
	if err != nil {
		return identity.User{}, err
	}
	return out, nil
}

func (s *RoutedLookup) UpdateProfile(ctx context.Context, session identity.Session, metadata command.Metadata, version int64, value identity.User) (command.Mutation, error) {
	var out command.Mutation
	err := s.owned(ctx, session.User.ID, func(ctx context.Context, store *Store) error {
		var err error
		out, err = store.UpdateProfile(ctx, session, metadata, version, value)
		return err
	})
	if err != nil {
		return command.Mutation{}, err
	}
	return out, nil
}

func (s *RoutedLookup) AuditWindow(ctx context.Context, actor string, window auditwire.Window) (auditwire.Page, error) {
	var out auditwire.Page
	err := s.owned(ctx, actor, func(ctx context.Context, store *Store) error {
		var err error
		out, err = store.AuditWindow(ctx, actor, window)
		return err
	})
	if err != nil {
		return auditwire.Page{}, err
	}
	return out, nil
}
