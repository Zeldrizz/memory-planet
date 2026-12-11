//go:build integration

package candidatecache

import (
	"context"
	"crypto/tls"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	wire "memoryplanet/contracts/discovery"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/testkit"
)

func redisFixture(t *testing.T) (*Redis, []byte, *redis.Client) {
	t.Helper()
	endpoint := testkit.Endpoint(t, "MP_TEST_REDIS_URL", "rediss")
	cfg, err := ParseConfig("single", endpoint.Host, os.Getenv("MP_TEST_REDIS_PASSWORD_FILE"), os.Getenv("MP_TEST_REDIS_CACHE_KEY_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	folder := filepath.Join(os.Getenv("MP_FIXTURE_DIR"), "pki", "discovery")
	r, key, err := Open(cfg, identitytls.Files{Certificate: filepath.Join(folder, "cert.pem"), Key: filepath.Join(folder, "key.pem"), CA: filepath.Join(folder, "ca.pem")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	deadline := time.Now().Add(3 * time.Second)
	for {
		err = r.client.Ping(context.Background()).Err()
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("TLS Redis fixture could not be reached")
		}
		time.Sleep(10 * time.Millisecond)
	}
	credentials, err := os.ReadFile(os.Getenv("MP_TEST_REDIS_OPERATOR_PASSWORD_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	options := *r.client.(*redis.Client).Options()
	options.Username = "fixture-operator"
	options.Password = strings.TrimSpace(string(credentials))
	admin := redis.NewClient(&options)
	t.Cleanup(func() { _ = admin.Close() })
	return r, key, admin
}

func TestRedisCacheActualColdWarmTTLAndIntegrity(t *testing.T) {
	r, secret, admin := redisFixture(t)
	ctx := context.Background()
	q := query()
	value := result(q)
	var calls atomic.Int64
	s, err := New(sourceFunc(func(context.Context, wire.CandidateQuery) (wire.Candidates, error) { calls.Add(1); return value, nil }), r, secret, nil)
	if err != nil {
		t.Fatal(err)
	}
	for range 5 {
		out, err := s.Candidates(ctx, q)
		if err != nil || len(out.IDs) != 1 || out.IDs[0] != value.IDs[0] {
			t.Fatal(out, err)
		}
	}
	if calls.Load() != 1 || testutil.ToFloat64(s.metrics.reads.WithLabelValues("hit")) != 4 {
		t.Fatal("actual Redis warm reads did not avoid source", calls.Load())
	}
	key, _ := cacheKey(q)
	ttl, err := admin.TTL(ctx, key).Result()
	if err != nil || ttl <= 0 || ttl > 30*time.Second {
		t.Fatal("Redis TTL not bounded", ttl, err)
	}
	if err = admin.Set(ctx, key, strings.Repeat("x", maxValueBytes+50000), time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	raw, err := r.Read(ctx, key)
	if err != nil || len(raw) != maxValueBytes+1 {
		t.Fatal("oversized Redis reply was not bounded", len(raw), err)
	}
	if _, err = s.Candidates(ctx, q); err != nil {
		t.Fatal("invalid cache blocked source", err)
	}
	if calls.Load() != 2 || testutil.ToFloat64(s.metrics.reads.WithLabelValues("invalid")) != 1 {
		t.Fatal("invalid cache reply did not fall back")
	}
	raw, err = admin.Get(ctx, key).Bytes()
	if err != nil {
		t.Fatal(err)
	}
	other := q
	other.Bounds.West += 0.1
	otherKey, _ := cacheKey(other)
	if err = admin.Set(ctx, otherKey, raw, time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Candidates(ctx, other); err != nil {
		t.Fatal(err)
	}
	if testutil.ToFloat64(s.metrics.reads.WithLabelValues("invalid")) != 2 {
		t.Fatal("cross-viewport cache replay accepted")
	}
	t.Log("One cold load followed by four genuine Redis hits; oversized and cross-scope values fell back safely")
}

func TestRedisCacheACLAndTLSAreRequired(t *testing.T) {
	r, _, admin := redisFixture(t)
	ctx := context.Background()
	for _, err := range []error{
		r.client.GetRange(ctx, "outside-cache", 0, 10).Err(),
		r.client.Del(ctx, "candidates:test").Err(),
		r.client.Keys(ctx, "*").Err(),
	} {
		if err == nil || !strings.Contains(err.Error(), "NOPERM") {
			t.Fatal("Discovery cache credentials exceeded ACL", err)
		}
	}
	plain := *r.client.(*redis.Client).Options()
	plain.TLSConfig = nil
	plain.Dialer = nil
	client := redis.NewClient(&plain)
	defer client.Close()
	if err := client.Ping(ctx).Err(); err == nil {
		t.Fatal("plaintext Redis connection accepted")
	}
	wrong := *r.client.(*redis.Client).Options()
	wrong.Password = strings.Repeat("x", 40)
	bad := redis.NewClient(&wrong)
	defer bad.Close()
	if err := bad.Ping(ctx).Err(); err == nil {
		t.Fatal("incorrect Redis password accepted")
	}
	options := *admin.Options()
	options.TLSConfig = options.TLSConfig.Clone()
	options.TLSConfig.Certificates = []tls.Certificate{}
	options.Dialer = nil
	noCertificate := redis.NewClient(&options)
	defer noCertificate.Close()
	if err := noCertificate.Ping(ctx).Err(); err == nil {
		t.Fatal("Redis accepted missing client certificate")
	}
	address := testkit.Endpoint(t, "MP_TEST_REDIS_URL", "rediss").Host
	conn, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	_, _ = conn.Write([]byte("*1\r\n$4\r\nPING\r\n"))
	reply := make([]byte, 16)
	n, _ := conn.Read(reply)
	if strings.Contains(string(reply[:n]), "PONG") {
		t.Fatal("TLS port also served plaintext RESP")
	}
}
