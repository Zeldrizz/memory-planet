package securetoken

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func TestAuthenticatedPayloadRejectsTamperingAndWrongPurpose(t *testing.T) {
	k := Keyring{Current: "one", Keys: map[string][]byte{"one": bytes.Repeat([]byte{7}, 32)}}
	sealed, err := k.Seal([]byte("reset token"), "mail")
	if err != nil {
		t.Fatal(err)
	}
	got, err := k.Open("one", sealed, "mail")
	if err != nil || string(got) != "reset token" {
		t.Fatal("roundtrip", err)
	}
	if _, err = k.Open("one", sealed, "journal"); err == nil {
		t.Fatal("purpose separation bypass")
	}
	sealed[len(sealed)-1] ^= 1
	if _, err = k.Open("one", sealed, "mail"); err == nil {
		t.Fatal("tamper accepted")
	}
}

func TestCursorBoundToViewerFilterAndExpiry(t *testing.T) {
	k := Keyring{Current: "one", Keys: map[string][]byte{"one": bytes.Repeat([]byte{9}, 32)}}
	now := time.Now()
	value, err := k.EncodeCursor(Cursor{Actor: "alice", Filter: "f", ExpiresAt: now.Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = k.DecodeCursor(value, "alice", "f", now); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		actor, filter string
		at            time.Time
	}{{"bob", "f", now}, {"alice", "g", now}, {"alice", "f", now.Add(2 * time.Minute)}} {
		if _, err = k.DecodeCursor(value, tc.actor, tc.filter, tc.at); err == nil {
			t.Fatal("cursor binding bypass", tc.actor, tc.filter)
		}
	}
}

func TestScopedCursorKeepsBoundedLongFiltersWithoutWideningPageCursors(t *testing.T) {
	k := Keyring{Current: "one", Keys: map[string][]byte{"one": bytes.Repeat([]byte{9}, 32)}}
	now := time.Now()
	filter := "cluster-v2:" + strings.Repeat("<", 500)
	token, err := k.EncodeCursor(Cursor{Actor: "alice", Filter: filter, ExpiresAt: now.Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if len(token) <= 2048 || len(token) > 8192 {
		t.Fatal("fixture did not exercise a bounded long token", len(token))
	}
	if _, err = k.DecodeScopedCursor(token, "alice", "cluster-v2:", now); err != nil {
		t.Fatal(err)
	}
	if _, err = k.DecodeCursor(token, "alice", filter, now); err == nil {
		t.Fatal("ordinary page cursor limit widened")
	}
	for _, tc := range []struct{ actor, prefix string }{{"bob", "cluster-v2:"}, {"alice", "other:"}} {
		if _, err = k.DecodeScopedCursor(token, tc.actor, tc.prefix, now); err == nil {
			t.Fatal("scope binding bypass")
		}
	}
	if _, err = k.EncodeCursor(Cursor{Actor: "alice", Filter: strings.Repeat("x", 9000), ExpiresAt: now.Add(time.Minute)}); err == nil {
		t.Fatal("unbounded signed cursor emitted")
	}
}
