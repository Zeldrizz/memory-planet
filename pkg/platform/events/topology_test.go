package events

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func TestStreamPolicyUsesExplicitCapacityAndDurability(t *testing.T) {
	for _, tc := range []struct {
		name, replicas, bytes string
		wantReplicas          int
		wantBytes             int64
	}{
		{"development", "1", "536870912", 1, 512 << 20},
		{"production", "3", "274877906944", 3, 256 << 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := ParseStreamPolicy(tc.replicas, tc.bytes)
			if err != nil {
				t.Fatal(err)
			}
			cfg, err := p.streamConfig("d6f5bb41-af3f-40c8-9d02-e21c97cadf13")
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Replicas != tc.wantReplicas || cfg.MaxBytes != tc.wantBytes || cfg.MaxAge != 7*24*time.Hour || cfg.Storage != jetstream.FileStorage || cfg.Discard != jetstream.DiscardNew {
				t.Fatalf("durability policy lost: %+v", cfg)
			}
		})
	}
}

func TestStreamPolicyRejectsMissingOrUnsafeSettings(t *testing.T) {
	for _, tc := range [][2]string{
		{"", "536870912"}, {"3", ""}, {"2", "536870912"},
		{"0", "536870912"}, {"-1", "536870912"}, {"3", "0"},
		{"3", "-1"}, {"3", "1024"}, {"3", "999999999999999999999999"},
	} {
		if _, err := ParseStreamPolicy(tc[0], tc[1]); err == nil {
			t.Errorf("accepted unsafe stream policy %q", tc)
		}
	}
	p := StreamPolicy{Replicas: 3, MaxBytes: 256 << 30}
	for _, epoch := range []string{"", "00000000-0000-0000-0000-000000000000", "bad"} {
		if _, err := p.streamConfig(epoch); err == nil {
			t.Errorf("accepted epoch %q", epoch)
		}
	}
}

func TestExistingStreamCannotSilentlyLoseDurabilityOrHistory(t *testing.T) {
	p := StreamPolicy{Replicas: 3, MaxBytes: 256 << 30}
	expected, err := p.streamConfig("d6f5bb41-af3f-40c8-9d02-e21c97cadf13")
	if err != nil {
		t.Fatal(err)
	}
	actual := expected
	actual.MaxMsgs, actual.MaxMsgsPerSubject = -1, -1
	if !compatibleStreamPolicy(actual, expected) {
		t.Fatal("normal server defaults rejected")
	}
	for _, change := range []func(*jetstream.StreamConfig){
		func(c *jetstream.StreamConfig) { c.Replicas = 1 },
		func(c *jetstream.StreamConfig) { c.MaxBytes = 512 << 20 },
		func(c *jetstream.StreamConfig) { c.MaxAge = time.Hour },
		func(c *jetstream.StreamConfig) { c.NoAck = true },
		func(c *jetstream.StreamConfig) { c.Discard = jetstream.DiscardOld },
		func(c *jetstream.StreamConfig) { c.MaxMsgs = 10 },
		func(c *jetstream.StreamConfig) { c.Subjects = []string{"mp.other.>"} },
	} {
		candidate := actual
		change(&candidate)
		if compatibleStreamPolicy(candidate, expected) {
			t.Error("unsafe existing stream accepted")
		}
	}
}
