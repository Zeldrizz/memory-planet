package identity

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
)

func TestSignedRoutingTokens(t *testing.T) {
	keys := security.Keyring{Current: "new", Keys: map[string][]byte{"new": bytes.Repeat([]byte{1}, 32), "old": bytes.Repeat([]byte{2}, 32)}}
	codec := routingTokens{keys: keys}
	owner := "123e4567-e89b-12d3-a456-426614174000"
	bucket, _ := shards.OwnerBucket(owner)
	for _, purpose := range []string{SessionPurpose, VerifyPurpose, ResetPurpose} {
		token, digest, err := codec.issue(owner, purpose)
		if err != nil {
			t.Fatal(err)
		}
		lookup, err := codec.lookup(token, purpose)
		if err != nil || lookup.Legacy || lookup.Bucket != bucket || !bytes.Equal(lookup.Hash, digest) || !lookup.Valid(purpose) {
			t.Fatal("wrong routing proof", lookup, err)
		}
		other := SessionPurpose
		if purpose == SessionPurpose {
			other = ResetPurpose
		}
		if _, err := codec.lookup(token, other); err == nil {
			t.Fatal("cross-purpose token accepted")
		}
		for part, value := range map[int]string{0: "mp2", 1: "dW5rbm93bg", 2: other, 3: "fff", 4: strings.Repeat("A", 43), 5: strings.Repeat("A", 43)} {
			changed := strings.Split(token, ".")
			changed[part] = value
			if _, err := codec.lookup(strings.Join(changed, "."), purpose); err == nil {
				t.Fatal("tampered token accepted", part)
			}
		}
		old := routingTokens{keys: security.Keyring{Current: "old", Keys: keys.Keys}}
		previous, _, err := old.issue(owner, purpose)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := codec.lookup(previous, purpose); err != nil {
			t.Fatal("retained key no longer verifies", err)
		}
		retired := routingTokens{keys: security.Keyring{Current: "new", Keys: map[string][]byte{"new": keys.Keys["new"]}}}
		if _, err := retired.lookup(previous, purpose); err == nil {
			t.Fatal("removed key still accepted")
		}
	}
	legacy, hash, err := security.Token()
	if err != nil {
		t.Fatal(err)
	}
	lookup, err := codec.lookup(legacy, SessionPurpose)
	if err != nil || !lookup.Legacy || lookup.Bucket != -1 || !bytes.Equal(hash, lookup.Hash) {
		t.Fatal("legacy token not recognized")
	}
	for _, bad := range []string{"", strings.Repeat("A", 257), strings.Repeat("a", 43), "mp1.x.SESSION.fff.short.x"} {
		if _, err := codec.lookup(bad, SessionPurpose); err == nil {
			t.Fatal("invalid input accepted")
		}
	}
}

type tokenSpy struct {
	Repository
	reads int
}

func (spy *tokenSpy) FindSession(context.Context, TokenLookup) (Session, error) {
	spy.reads++
	return Session{}, nil
}
func (spy *tokenSpy) ChallengeCredential(context.Context, TokenLookup, string) (Credential, error) {
	spy.reads++
	return Credential{}, nil
}

func TestInvalidRoutingProofNeverReachesRepository(t *testing.T) {
	keys := security.Keyring{Current: "test", Keys: map[string][]byte{"test": bytes.Repeat([]byte{3}, 32)}}
	spy := &tokenSpy{}
	service := &Service{repo: spy, tokens: routingTokens{keys: keys}}
	token, _, err := service.tokens.issue("123e4567-e89b-12d3-a456-426614174000", SessionPurpose)
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(token, ".")
	parts[3] = "fff"
	if _, _, err := service.Authenticate(context.Background(), strings.Join(parts, ".")); err == nil {
		t.Fatal("forged hint accepted")
	}
	if err := service.Verify(context.Background(), token, "irrelevant"); err == nil {
		t.Fatal("session used as verification token")
	}
	if err := service.Reset(context.Background(), token, "irrelevant"); err == nil {
		t.Fatal("session used as reset token")
	}
	if spy.reads != 0 {
		t.Fatal("invalid proof reached database", spy.reads)
	}
}

type unavailableChallenge struct{ Repository }

func (unavailableChallenge) ChallengeCredential(context.Context, TokenLookup, string) (Credential, error) {
	return Credential{}, fault.New("dependency_unavailable")
}

func TestChallengeOutageIsNotAnInvalidToken(t *testing.T) {
	keys := security.Keyring{Current: "test", Keys: map[string][]byte{"test": bytes.Repeat([]byte{3}, 32)}}
	service := &Service{repo: unavailableChallenge{}, tokens: routingTokens{keys: keys}}
	for _, purpose := range []string{VerifyPurpose, ResetPurpose} {
		token, _, err := service.tokens.issue("123e4567-e89b-12d3-a456-426614174000", purpose)
		if err != nil {
			t.Fatal(err)
		}
		if purpose == VerifyPurpose {
			err = service.Verify(context.Background(), token, "irrelevant")
		} else {
			err = service.Reset(context.Background(), token, "irrelevant")
		}
		if fault.Code(err) != "dependency_unavailable" {
			t.Fatal("database failure hidden as token error", purpose, err)
		}
	}
}
