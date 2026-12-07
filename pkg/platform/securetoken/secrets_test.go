package securetoken

import (
	"bytes"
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
