package paging_test

import (
	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
	security "memoryplanet/platform/securetoken"
	"testing"
	"time"
)

func TestCursorScopeExpiryAndPageBoundary(t *testing.T) {
	keys := security.Keyring{Current: "test", Keys: map[string][]byte{"test": make([]byte, 32)}}
	now := time.Now()
	q, err := paging.Decode(keys, "alice", "tags", "", 2, now)
	if err != nil {
		t.Fatal(err)
	}
	page, err := paging.Complete(keys, q, []string{"a", "b", "c"}, func(s string) string { return s })
	if err != nil || len(page.Items) != 2 || page.NextCursor == "" {
		t.Fatal(page, err)
	}
	next, err := paging.Decode(keys, "alice", "tags", page.NextCursor, 1, now.Add(time.Second))
	if err != nil || next.After != "b" || !next.Cutoff.Equal(now) {
		t.Fatal(next, err)
	}
	for _, test := range []struct {
		actor, scope, token string
		now                 time.Time
	}{
		{"bob", "tags", page.NextCursor, now},
		{"alice", "friends", page.NextCursor, now},
		{"alice", "tags", page.NextCursor + "x", now},
		{"alice", "tags", page.NextCursor, now.Add(16 * time.Minute)},
	} {
		if _, err := paging.Decode(
			keys,
			test.actor,
			test.scope,
			test.token,
			2,
			test.now,
		); fault.Code(
			err,
		) != "invalid_cursor" {
			t.Fatal("accepted invalid continuation", err)
		}
	}
	for _, limit := range []int{-1, 0, 101} {
		if _, err := paging.Decode(
			keys,
			"alice",
			"tags",
			"",
			limit,
			now,
		); fault.Code(
			err,
		) != "invalid_request" {
			t.Fatal("unbounded page", err)
		}
	}
	last, err := paging.Complete(keys, next, []string{"c"}, func(s string) string { return s })
	if err != nil || last.NextCursor != "" || len(last.Items) != 1 {
		t.Fatal(last, err)
	}
}
