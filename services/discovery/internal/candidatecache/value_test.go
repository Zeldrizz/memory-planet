package candidatecache

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/discovery"
)

func TestSignedValueRejectsTamperingTruncationAndCrossScopeReplay(t *testing.T) {
	q := query()
	value := result(q)
	key, _ := cacheKey(q)
	secret := []byte(strings.Repeat("s", 32))
	raw, err := seal(secret, key, value)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := unseal(secret, key, raw, q); !ok || got.IDs[0] != value.IDs[0] {
		t.Fatal("signed value rejected")
	}
	cases := [][]byte{[]byte(`{`), append(append([]byte{}, raw...), []byte(` {}`)...), []byte(strings.Replace(string(raw), value.IDs[0], uuid.NewString(), 1)), raw[:len(raw)-1], []byte(strings.Repeat("x", maxValueBytes+1))}
	for _, body := range cases {
		if _, ok := unseal(secret, key, body, q); ok {
			t.Fatal("invalid cache value accepted")
		}
	}
	if _, ok := unseal(secret, "different-key", raw, q); ok {
		t.Fatal("cross-key replay accepted")
	}
	if _, ok := unseal([]byte(strings.Repeat("k", 32)), key, raw, q); ok {
		t.Fatal("wrong signer accepted")
	}
	value.IDs = make([]string, wire.CandidateLimit)
	for i := range value.IDs {
		value.IDs[i] = uuid.NewString()
	}
	raw, err = seal(secret, key, value)
	if err != nil || len(raw) > maxValueBytes {
		t.Fatal("complete maximum-size list exceeded budget", len(raw), err)
	}
	if _, ok := unseal(secret, key, raw, q); !ok {
		t.Fatal("valid maximum list rejected")
	}
	t.Logf("4096 UUIDs: %d bytes in signed cache envelope", len(raw))
	for _, change := range []func(*wire.Candidates){
		func(v *wire.Candidates) { v.Generation++ }, func(v *wire.Candidates) { v.Tombstoned = true },
		func(v *wire.Candidates) { v.Complete = false }, func(v *wire.Candidates) { v.IDs = nil },
		func(v *wire.Candidates) { v.IDs = []string{"not-uuid"} },
		func(v *wire.Candidates) { v.IDs = []string{value.IDs[0], value.IDs[0]} },
		func(v *wire.Candidates) { v.IDs = append(v.IDs, uuid.NewString()) },
	} {
		other := clone(value)
		change(&other)
		body, err := seal(secret, key, other)
		if err == nil {
			if _, ok := unseal(secret, key, body, q); ok {
				t.Fatal("ineligible signed proof accepted")
			}
		}
	}
	var item envelope
	if err = json.Unmarshal(raw, &item); err != nil {
		t.Fatal(err)
	}
	item.Version = 2
	body, _ := json.Marshal(item)
	if _, ok := unseal(secret, key, body, q); ok {
		t.Fatal("unsupported envelope version accepted")
	}
}

func TestCacheConfigurationRejectsUnsafeOrAmbiguousEndpoints(t *testing.T) {
	for _, c := range []struct{ mode, address, password, key string }{
		{"", "redis:6379", "p", "k"}, {"single", "", "p", "k"}, {"single", "redis:6379", "", "k"},
		{"single", "redis://user:secret@host:6379", "p", "k"}, {"single", "redis:0", "p", "k"},
		{"single", "redis:65536", "p", "k"}, {"single", " redis:6379", "p", "k"},
		{"cluster", "redis:6379,redis:6379", "p", "k"}, {"single", "a:6379,b:6379", "p", "k"},
	} {
		if _, err := ParseConfig(c.mode, c.address, c.password, c.key); err == nil {
			t.Fatal("invalid cache configuration accepted", c.mode)
		}
	}
	for _, c := range []struct{ mode, address string }{{"", ""}, {"off", "a:6379"}, {"single", "redis:6379"}, {"cluster", "[::1]:6379,cache.example:6379"}} {
		if _, err := ParseConfig(c.mode, c.address, "p", "k"); err != nil {
			t.Fatal("valid cache configuration rejected", err)
		}
	}
}

func TestCircuitIgnoresStaleTicketsAndReleasesCancelledHalfOpenProbe(t *testing.T) {
	var b breaker
	now := time.Now()
	ticket, ok := b.allow(now)
	if !ok {
		t.Fatal("closed circuit blocked")
	}
	b.finish(ticket, now, false)
	b.finish(ticket, now, true)
	if _, ok = b.allow(now); ok {
		t.Fatal("late success reset failure")
	}
	ticket, ok = b.allow(now.Add(openInterval))
	if !ok {
		t.Fatal("half-open probe blocked")
	}
	if _, ok = b.allow(now.Add(openInterval)); ok {
		t.Fatal("multiple half-open probes")
	}
	b.abandon(ticket)
	ticket, ok = b.allow(now.Add(openInterval))
	if !ok {
		t.Fatal("cancelled probe stuck")
	}
	b.finish(ticket, now, true)
	if _, ok = b.allow(now); !ok {
		t.Fatal("healthy cache not restored")
	}
	b.finish(ticket, now, false)
	if _, ok = b.allow(now); !ok {
		t.Fatal("stale failure reopened circuit")
	}
}
