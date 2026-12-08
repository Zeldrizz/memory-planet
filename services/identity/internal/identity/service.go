package identity

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
)

type Credential struct {
	User         User
	PasswordHash string
}

type EmailChallenge struct {
	TokenHash     []byte
	EncryptedMail []byte
	KeyID         string
	Purpose       string
	ExpiresAt     time.Time
}

type SessionInfo struct {
	ID         string    `json:"id"`
	CreatedAt  time.Time `json:"created_at"`
	LastSeenAt time.Time `json:"last_seen_at"`
	ExpiresAt  time.Time `json:"expires_at"`
	Current    bool      `json:"current"`
}

type Repository interface {
	Register(context.Context, Registration, string, EmailChallenge) error
	CredentialByEmail(context.Context, string) (Credential, error)
	CredentialByID(context.Context, string) (Credential, error)
	VerifyEmail(context.Context, []byte, string, int64) error
	ChallengeCredential(context.Context, TokenLookup, string) (Credential, error)
	AddChallenge(context.Context, string, int64, EmailChallenge) error
	ResetPassword(context.Context, TokenLookup, string) error
	CreateSession(context.Context, string, int64, []byte, string) (Session, error)
	FindSession(context.Context, TokenLookup) (Session, error)
	RevokeSession(context.Context, string, string) error
	RevokeAllSessions(context.Context, string) error
	Sessions(context.Context, string, string) ([]SessionInfo, error)
	ChangePassword(context.Context, string, int64, string) error
	HitRateLimit(context.Context, []byte, time.Duration, int) (bool, error)
}

type Service struct {
	repo         Repository
	csrf, outbox security.Keyring
	tokens       routingTokens
	origin       string
	hashing      chan struct{}
	dummyHash    string
}

func NewService(repo Repository, csrf, outbox security.Keyring, origin string) (*Service, error) {
	dummy, err := HashPassword("not-a-real-account-password")
	if err != nil {
		return nil, err
	}
	return &Service{
		repo:      repo,
		csrf:      csrf,
		tokens:    routingTokens{keys: csrf},
		outbox:    outbox,
		origin:    origin,
		hashing:   make(chan struct{}, 2),
		dummyHash: dummy,
	}, nil
}

func (s *Service) withHash(ctx context.Context, fn func() error) error {
	select {
	case s.hashing <- struct{}{}:
		defer func() { <-s.hashing }()
		return fn()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Service) Limit(ctx context.Context, key string, window time.Duration, max int) error {
	allowed, err := s.repo.HitRateLimit(ctx, security.Hash(key), window, max)
	if err != nil {
		return err
	}
	if !allowed {
		return fault.New("rate_limited")
	}
	return nil
}

func (s *Service) Register(ctx context.Context, r Registration) error {
	if err := r.Normalize(); err != nil {
		return err
	}
	var hash string
	if err := s.withHash(
		ctx,
		func() error { var err error; hash, err = HashPassword(r.Password); return err },
	); err != nil {
		return err
	}
	r.ID = uuid.NewString()
	challenge, err := s.mailChallenge(r.ID, r.Email, VerifyPurpose)
	if err != nil {
		return err
	}
	r.Password = ""
	return s.repo.Register(ctx, r, hash, challenge)
}

func (s *Service) Verify(ctx context.Context, token, password string) error {
	key, err := s.tokens.lookup(token, VerifyPurpose)
	if err != nil {
		return fault.New("invalid_token")
	}
	c, err := s.repo.ChallengeCredential(ctx, key, VerifyPurpose)
	if err != nil {
		if fault.Code(err) == "resource_not_found" {
			return fault.New("invalid_token")
		}
		return err
	}
	valid := false
	if err = s.withHash(
		ctx,
		func() error { valid = CheckPassword(password, c.PasswordHash); return nil },
	); err != nil {
		return err
	}
	if !valid {
		return fault.New("invalid_credentials")
	}
	return s.repo.VerifyEmail(ctx, security.Hash(token), c.User.ID, c.User.AuthVersion)
}

func (s *Service) RequestChallenge(ctx context.Context, email, purpose string) error {
	value, err := NormalizeEmail(email)
	if err != nil {
		return err
	}
	c, err := s.repo.CredentialByEmail(ctx, value)
	if fault.Code(err) == "resource_not_found" {
		return nil
	}
	if err != nil {
		return err
	}
	if c.User.Blocked || (c.User.State != "ACTIVE" && c.User.State != "PENDING_VERIFICATION") {
		return nil
	}
	if purpose == "VERIFY_EMAIL" && c.User.State != "PENDING_VERIFICATION" {
		return nil
	}
	challenge, err := s.mailChallenge(c.User.ID, value, purpose)
	if err != nil {
		return err
	}
	return s.repo.AddChallenge(ctx, c.User.ID, c.User.AuthVersion, challenge)
}

func (s *Service) Reset(ctx context.Context, token, password string) error {
	key, err := s.tokens.lookup(token, ResetPurpose)
	if err != nil {
		return fault.New("invalid_token")
	}
	if _, err := s.repo.ChallengeCredential(ctx, key, ResetPurpose); err != nil {
		if fault.Code(err) == "resource_not_found" {
			return fault.New("invalid_token")
		}
		return err
	}
	var hash string
	if err := s.withHash(
		ctx,
		func() error { var err error; hash, err = HashPassword(password); return err },
	); err != nil {
		return err
	}
	return s.repo.ResetPassword(ctx, key, hash)
}

type LoginResult struct {
	User        User
	Token, CSRF string
	ExpiresAt   time.Time
}

func (s *Service) Login(ctx context.Context, email, password string) (LoginResult, error) {
	var result LoginResult
	email, err := NormalizeEmail(email)
	if err != nil {
		return result, fault.New("invalid_credentials")
	}
	c, lookupErr := s.repo.CredentialByEmail(ctx, email)
	if lookupErr != nil && fault.Code(lookupErr) != "resource_not_found" {
		return result, lookupErr
	}
	hash := c.PasswordHash
	if lookupErr != nil {
		hash = s.dummyHash
	}
	valid := false
	if err = s.withHash(ctx, func() error { valid = CheckPassword(password, hash); return nil }); err != nil {
		return result, err
	}
	if !valid || lookupErr != nil {
		return result, fault.New("invalid_credentials")
	}
	if c.User.Blocked {
		return result, fault.New("account_blocked")
	}
	if c.User.State == "PENDING_VERIFICATION" {
		return result, fault.New("email_verification_required")
	}
	if c.User.State != "ACTIVE" {
		return result, fault.New("invalid_credentials")
	}
	token, digest, err := s.tokens.issue(c.User.ID, SessionPurpose)
	if err != nil {
		return result, err
	}
	session, err := s.repo.CreateSession(ctx, c.User.ID, c.User.AuthVersion, digest, s.csrf.Current)
	if err != nil {
		return result, err
	}
	csrf, err := s.csrf.MAC(s.csrf.Current, "memory-planet/csrf/v1", token)
	if err != nil {
		return result, err
	}
	return LoginResult{
		User:      session.User,
		Token:     token,
		CSRF:      csrf,
		ExpiresAt: session.AbsoluteExpiresAt,
	}, nil
}

func (s *Service) Authenticate(ctx context.Context, token string) (Session, string, error) {
	key, err := s.tokens.lookup(token, SessionPurpose)
	if err != nil {
		return Session{}, "", fault.New("authentication_required")
	}
	session, err := s.repo.FindSession(ctx, key)
	if err != nil {
		if fault.Code(err) == "resource_not_found" {
			return Session{}, "", fault.New("authentication_required")
		}
		return Session{}, "", err
	}
	csrf, err := s.csrf.MAC(session.CSRFKeyID, "memory-planet/csrf/v1", token)
	if err != nil {
		return Session{}, "", fault.New("authentication_required")
	}
	return session, csrf, nil
}

func (s *Service) Logout(ctx context.Context, user, session string) error {
	return s.repo.RevokeSession(ctx, user, session)
}

func (s *Service) Sessions(ctx context.Context, user, current string) ([]SessionInfo, error) {
	return s.repo.Sessions(ctx, user, current)
}

func (s *Service) CheckCurrentPassword(ctx context.Context, user, password string) (Credential, error) {
	c, err := s.repo.CredentialByID(ctx, user)
	if err != nil {
		return c, err
	}
	valid := false
	if err = s.withHash(
		ctx,
		func() error { valid = CheckPassword(password, c.PasswordHash); return nil },
	); err != nil {
		return c, err
	}
	if !valid {
		return c, fault.New("invalid_credentials")
	}
	return c, nil
}

func (s *Service) LogoutAll(ctx context.Context, user, password string) error {
	if _, err := s.CheckCurrentPassword(ctx, user, password); err != nil {
		return err
	}
	return s.repo.RevokeAllSessions(ctx, user)
}

func (s *Service) ChangePassword(ctx context.Context, user, current, next string) error {
	c, err := s.CheckCurrentPassword(ctx, user, current)
	if err != nil {
		return err
	}
	var hash string
	if err = s.withHash(
		ctx,
		func() error { var e error; hash, e = HashPassword(next); return e },
	); err != nil {
		return err
	}
	return s.repo.ChangePassword(ctx, user, c.User.AuthVersion, hash)
}

func (s *Service) mailChallenge(owner, email, purpose string) (EmailChallenge, error) {
	token, digest, err := s.tokens.issue(owner, purpose)
	if err != nil {
		return EmailChallenge{}, err
	}
	path, subject, ttl := "verify", "Подтвердите адрес Memory Planet", 24*time.Hour
	if purpose == "RESET_PASSWORD" {
		path, subject, ttl = "reset", "Восстановление доступа Memory Planet", 30*time.Minute
	}
	if purpose != "VERIFY_EMAIL" && purpose != "RESET_PASSWORD" {
		return EmailChallenge{}, fmt.Errorf("unknown email purpose")
	}
	// Fragment stays out of HTTP access logs and Referer headers.
	link := strings.TrimSuffix(s.origin, "/") + "/" + path + "#token=" + token
	payload, err := json.Marshal(
		map[string]string{
			"to":      email,
			"subject": subject,
			"body":    "Memory Planet\n\n" + subject + ":\n" + link + "\n\nЕсли вы не отправляли запрос, проигнорируйте письмо.",
		},
	)
	if err != nil {
		return EmailChallenge{}, err
	}
	sealed, err := s.outbox.Seal(payload, "memory-planet/mail/v1")
	if err != nil {
		return EmailChallenge{}, err
	}
	return EmailChallenge{
		TokenHash:     digest,
		EncryptedMail: sealed,
		KeyID:         s.outbox.Current,
		Purpose:       purpose,
		ExpiresAt:     time.Now().Add(ttl),
	}, nil
}
