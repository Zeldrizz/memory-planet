package shards

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func testSpec() Spec {
	return Spec{
		Format:        1,
		MapVersion:    1,
		Service:       "discovery",
		RecoveryEpoch: "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93",
		Shards: []Endpoint{
			{ID: "discovery-00", DSNFile: "00.dsn"},
			{ID: "discovery-01", DSNFile: "01.dsn"},
		},
		Placements: []Placement{
			{First: 0, Last: 2047, ShardID: "discovery-00", Generation: 1},
			{First: 2048, Last: 4095, ShardID: "discovery-01", Generation: 1},
		},
	}
}

func TestCanonicalOwnerHashAndExactCoverage(t *testing.T) {
	for owner, want := range map[string]int{
		"00000000-0000-0000-0000-000000000001": 1987,
		"123e4567-e89b-12d3-a456-426614174000": 518,
		"adfc0d35-6c8a-40b3-a994-ce91a4ad7e93": 3448,
	} {
		got, err := OwnerBucket(owner)
		if err != nil || got != want {
			t.Fatal("SHA-256 UUID byte-order vector differs", got, want, err)
		}
	}
	c, err := NewCatalog(testSpec())
	if err != nil {
		t.Fatal(err)
	}
	seen := map[int]bool{}
	for i := range BucketCount {
		route, err := c.Bucket(i)
		if err != nil || route.Bucket != i || route.Generation != 1 {
			t.Fatal("missing bucket", i, err)
		}
		seen[route.Bucket] = true
	}
	if len(seen) != BucketCount {
		t.Fatal("routing space is incomplete")
	}
	for _, bad := range []string{"", "00000000-0000-0000-0000-000000000000", "{adfc0d35-6c8a-40b3-a994-ce91a4ad7e93}", "ADFC0D35-6C8A-40B3-A994-CE91A4AD7E93"} {
		if _, err := c.Owner(bad); err == nil {
			t.Fatal("noncanonical owner accepted")
		}
	}
}

func TestCatalogueRejectsAmbiguousOrUnsafeAssignments(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Spec)
	}{
		{"gap", func(s *Spec) { s.Placements[1].First++ }},
		{"overlap", func(s *Spec) { s.Placements[1].First-- }},
		{"missing tail", func(s *Spec) { s.Placements[1].Last-- }},
		{"unknown shard", func(s *Spec) { s.Placements[1].ShardID = "foreign" }},
		{"zero generation", func(s *Spec) { s.Placements[0].Generation = 0 }},
		{"duplicate endpoint", func(s *Spec) { s.Shards[1].ID = s.Shards[0].ID }},
		{"shared file", func(s *Spec) { s.Shards[1].DSNFile = s.Shards[0].DSNFile }},
		{"path escape", func(s *Spec) { s.Shards[0].DSNFile = "../private" }},
		{"absolute file", func(s *Spec) { s.Shards[0].DSNFile = "/private" }},
		{"unused endpoint", func(s *Spec) { s.Shards = append(s.Shards, Endpoint{ID: "discovery-02", DSNFile: "02.dsn"}) }},
		{"empty epoch", func(s *Spec) { s.RecoveryEpoch = "00000000-0000-0000-0000-000000000000" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testSpec()
			tc.change(&s)
			if _, err := NewCatalog(s); err == nil {
				t.Fatal("unsafe catalogue accepted")
			}
		})
	}
	raw, _ := json.Marshal(testSpec())
	for _, bad := range []string{string(raw) + "{}", strings.Replace(string(raw), `"format":1`, `"format":1,"typo":true`, 1), strings.Repeat(" ", (1<<20)+1)} {
		if _, err := Parse(strings.NewReader(bad)); err == nil {
			t.Fatal("unsafe JSON accepted")
		}
	}
}

func TestGroupsDeduplicateWithoutChangingMapAndUseStableShardOrder(t *testing.T) {
	s := testSpec()
	c, err := NewCatalog(s)
	if err != nil {
		t.Fatal(err)
	}
	owners := []string{"00000000-0000-0000-0000-000000000001", "123e4567-e89b-12d3-a456-426614174000", "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"}
	groups, err := c.Groups(append(owners, owners...))
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for i, g := range groups {
		if i > 0 && groups[i-1].ShardID >= g.ShardID {
			t.Fatal("unstable shard lock order")
		}
		for _, o := range g.Owners {
			route, _ := c.Owner(o)
			if route.ShardID != g.ShardID {
				t.Fatal("owner sent to the wrong shard")
			}
			n++
		}
	}
	if n != len(owners) {
		t.Fatal("owner lost or duplicated")
	}
	s.Shards[0].ID = "modified"
	e := c.Endpoints()
	e[0].ID = "modified"
	if c.Endpoints()[0].ID != "discovery-00" {
		t.Fatal("caller mutated the catalogue")
	}
	if _, err := c.Groups(append(owners, "invalid")); err == nil {
		t.Fatal("partial owner batch accepted")
	}
}

func TestShardBulkheadCannotConsumeOtherShardsAndCancellationReleasesSlots(t *testing.T) {
	r := &Router{active: make(chan struct{}, 2), pending: make(chan struct{}, 1), wait: time.Second}
	first, second := &shard{active: make(chan struct{}, 1)}, &shard{active: make(chan struct{}, 1)}
	one, err := r.acquire(context.Background(), first)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.acquire(context.Background(), first); !errors.Is(err, ErrBusy) {
		t.Fatal("per-shard bulkhead did not reject pressure")
	}
	two, err := r.acquire(context.Background(), second)
	if err != nil {
		t.Fatal("one shard consumed the other shard's admission", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	third := &shard{active: make(chan struct{}, 1)}
	if _, err := r.acquire(ctx, third); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if len(third.active) != 0 {
		t.Fatal("cancelled admission leaked a slot")
	}
	one()
	two()
	if len(r.active) != 0 || len(r.pending) != 0 || len(first.active) != 0 || len(second.active) != 0 {
		t.Fatal("admission leaked capacity")
	}
}

func TestCatalogueRequiresAnExplicitSupportedConnectionMode(t *testing.T) {
	raw, err := json.Marshal(testSpec())
	if err != nil {
		t.Fatal(err)
	}
	baseline, err := Parse(strings.NewReader(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"direct", "transaction_pool"} {
		t.Run(mode, func(t *testing.T) {
			input := strings.Replace(string(raw), `"dsn_file":"00.dsn"`, `"dsn_file":"00.dsn","connection_mode":"`+mode+`"`, 1)
			catalog, err := Parse(strings.NewReader(input))
			if err != nil {
				t.Fatal("explicit connection mode rejected", err)
			}
			if catalog.ControlCommitment() != baseline.ControlCommitment() {
				t.Fatal("connection transport changed data authority")
			}
		})
	}
	for _, mode := range []string{"transaction", "prefer", "plain", "TRANSACTION_POOL"} {
		input := strings.Replace(string(raw), `"dsn_file":"00.dsn"`, `"dsn_file":"00.dsn","connection_mode":"`+mode+`"`, 1)
		if _, err := Parse(strings.NewReader(input)); err == nil {
			t.Fatal("unsupported connection mode accepted", mode)
		}
	}
}
