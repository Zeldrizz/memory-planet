//go:build integration

package postgres_test

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/discovery"
	"memoryplanet/discovery/internal/candidatecache"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/testkit"
)

type countedCandidates struct {
	source candidatecache.Source
	calls  atomic.Int64
}

func (c *countedCandidates) Candidates(ctx context.Context, q wire.CandidateQuery) (wire.Candidates, error) {
	c.calls.Add(1)
	return c.source.Candidates(ctx, q)
}

func TestRedisCacheServesCompletedPostgresProjectionAndSeparatesNewRevision(t *testing.T) {
	_, store := catalogFixture(t)
	ctx := context.Background()
	owner := uuid.NewString()
	schedule(t, store, owner, 1, 4)
	build, err := store.ClaimBuild(ctx)
	if err != nil {
		t.Fatal(err)
	}
	point := wire.Point{ID: uuid.NewString(), Longitude: 69.25, Latitude: 41.31}
	q := candidateQuery(store, owner, 4)
	if err = store.ApplyPage(ctx, build, wire.SnapshotPage{Revision: q.Revision, Items: []wire.Point{point}}); err != nil {
		t.Fatal(err)
	}
	endpoint := testkit.Endpoint(t, "MP_TEST_REDIS_URL", "rediss")
	cfg, err := candidatecache.ParseConfig("single", endpoint.Host, os.Getenv("MP_TEST_REDIS_PASSWORD_FILE"), os.Getenv("MP_TEST_REDIS_CACHE_KEY_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	folder := filepath.Join(os.Getenv("MP_FIXTURE_DIR"), "pki", "discovery")
	cache, secret, err := candidatecache.Open(cfg, identitytls.Files{Certificate: filepath.Join(folder, "cert.pem"), Key: filepath.Join(folder, "key.pem"), CA: filepath.Join(folder, "ca.pem")})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	source := &countedCandidates{source: store}
	service, err := candidatecache.New(source, cache, secret, nil)
	if err != nil {
		t.Fatal(err)
	}
	for range 5 {
		out, err := service.Candidates(ctx, q)
		if err != nil || !out.Complete || len(out.IDs) != 1 || out.IDs[0] != point.ID {
			t.Fatal("cache changed the authoritative projection", out, err)
		}
	}
	if source.calls.Load() != 1 {
		t.Fatal("warm Redis calls still queried PostgreSQL", source.calls.Load())
	}
	schedule(t, store, owner, 1, 5)
	next := candidateQuery(store, owner, 5)
	before := source.calls.Load()
	for range 2 {
		out, err := service.Candidates(ctx, next)
		if err != nil || out.Complete || len(out.IDs) != 0 {
			t.Fatal("partial new revision became visible", out, err)
		}
	}
	if source.calls.Load() != before+2 {
		t.Fatal("partial projection cached")
	}
	build, err = store.ClaimBuild(ctx)
	if err != nil {
		t.Fatal(err)
	}
	other := wire.Point{ID: uuid.NewString(), Longitude: 70, Latitude: 42}
	if err = store.ApplyPage(ctx, build, wire.SnapshotPage{Revision: next.Revision, Items: []wire.Point{point, other}}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		out, err := service.Candidates(ctx, next)
		if err != nil || !out.Complete || len(out.IDs) != 2 || out.Revision != next.Revision {
			t.Fatal("completed revision failed", out, err)
		}
	}
	if source.calls.Load() != before+3 {
		t.Fatal("new revision did not warm independently", source.calls.Load())
	}
	t.Log("Real PostgreSQL projection queried once for five reads; an incomplete new revision stayed uncached, then warmed after publication")
}
