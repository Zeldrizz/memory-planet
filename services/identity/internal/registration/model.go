// Package registration coordinates globally unique login reservations. Each
// repository operation is one local transaction; no SQL lease spans a remote
// call. Only a durable, immutable decision allows publication or compensation.
package registration

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/platform/shards"
)

const (
	Pending = "PENDING"
	Commit  = "COMMIT"
	Abort   = "ABORT"
)

var ErrIdle = errors.New("no registration ready")
var ErrLease = errors.New("registration lease no longer current")
var ErrDecision = errors.New("registration decision or binding mismatch")

type Binding struct {
	ID                string `json:"id"`
	Owner             string `json:"owner"`
	Epoch             string `json:"epoch"`
	Hash              string `json:"hash"`
	CoordinatorBucket int    `json:"coordinator_bucket"`
	OwnerBucket       int    `json:"owner_bucket"`
	HandleBucket      int    `json:"handle_bucket"`
}

type Payload struct {
	Owner        string                  `json:"owner"`
	Registration identity.Registration   `json:"registration"`
	PasswordHash string                  `json:"password_hash"`
	Challenge    identity.EmailChallenge `json:"challenge"`
}

type Work struct {
	Binding                Binding
	Email, Handle          string
	Payload                []byte
	KeyID, Lease, Decision string
}

// Proof authorizes only the immutable decision over this exact binding. It has
// no user data or password. Participants retain terminal command markers so a
// late worker cannot recreate a reservation or publish an aborted account.
type Proof struct {
	Binding  Binding `json:"binding"`
	Decision string  `json:"decision"`
	KeyID    string  `json:"key_id"`
	MAC      string  `json:"mac"`
}

func PrincipalBucket(kind, login string) (int, error) {
	if kind != "email" && kind != "handle" {
		return 0, ErrDecision
	}
	if login == "" || len(login) > 254 || strings.TrimSpace(login) != login || strings.ToLower(login) != login {
		return 0, ErrDecision
	}
	digest := sha256.Sum256([]byte(kind + "\x00" + login))
	return int(digest[0])<<4 | int(digest[1])>>4, nil
}

func canonicalID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}
func (b Binding) Valid() bool {
	bucket, err := shards.OwnerBucket(b.Owner)
	return canonicalID(b.ID) && canonicalID(b.Epoch) && err == nil && bucket == b.OwnerBucket &&
		len(b.Hash) == 64 && strings.Trim(b.Hash, "0123456789abcdef") == "" &&
		b.CoordinatorBucket >= 0 && b.CoordinatorBucket < shards.BucketCount && b.HandleBucket >= 0 && b.HandleBucket < shards.BucketCount
}

func (w Work) Valid() bool {
	email, err := identity.NormalizeEmail(w.Email)
	eb, eerr := PrincipalBucket("email", w.Email)
	hb, herr := PrincipalBucket("handle", w.Handle)
	return w.Binding.Valid() && err == nil && email == w.Email && identity.ValidHandle(w.Handle) && eerr == nil && herr == nil &&
		eb == w.Binding.CoordinatorBucket && hb == w.Binding.HandleBucket &&
		(w.Decision == Pending || w.Decision == Commit || w.Decision == Abort)
}

func (p Payload) validate(w Work) error {
	if !w.Valid() || p.Owner != w.Binding.Owner || p.Registration.Email != w.Email || p.Registration.Handle != w.Handle ||
		p.Registration.Password != "" || p.Registration.DisplayName == "" || len(p.Registration.DisplayName) > 400 ||
		(p.Registration.Locale != "ru" && p.Registration.Locale != "en") || !strings.HasPrefix(p.PasswordHash, "$argon2id$") || len(p.PasswordHash) > 512 ||
		p.Challenge.Purpose != identity.VerifyPurpose || len(p.Challenge.TokenHash) != 32 || len(p.Challenge.EncryptedMail) == 0 || len(p.Challenge.EncryptedMail) > 8192 ||
		p.Challenge.KeyID == "" || p.Challenge.ExpiresAt.IsZero() {
		return ErrDecision
	}
	return nil
}

func proofBytes(b Binding, decision string) []byte {
	encoded, _ := json.Marshal(struct {
		Format   int     `json:"format"`
		Binding  Binding `json:"binding"`
		Decision string  `json:"decision"`
	}{1, b, decision})
	return encoded
}

type Repository interface {
	Start(context.Context, Work) error
	Claim(context.Context) (Work, error)
	ReserveHandle(context.Context, Work) (bool, error)
	StageOwner(context.Context, Work) error
	Decide(context.Context, Work, string) (Work, error)
	PublishOwner(context.Context, Work, Payload, Proof) error
	ApplyHandle(context.Context, Work, Proof) error
	Finish(context.Context, Work, Proof) error
	Retry(context.Context, Work) error
}

const WorkTimeout = 5 * time.Second
