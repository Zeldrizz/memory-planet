//go:build integration

package witness

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
	wire "memoryplanet/contracts/privacy"
)

func testEnvelope() wire.Envelope {
	return wire.Envelope{ID: uuid.NewString(), KeyID: "fixture", Digest: strings.Repeat("a", 64), Ciphertext: make([]byte, 28), SchemaVersion: 2, Producer: "memories"}
}

func nativeLedger(t *testing.T) (*Ledger, Config) {
	t.Helper()
	store, config := nativeObjects(t)
	ledger := &Ledger{config: config, objects: store}
	if err := ledger.Initialize(t.Context()); err != nil {
		t.Fatal("initialize independent ledger", err)
	}
	return ledger, config
}

func TestNativeWitnessHistoryAndEpochFence(t *testing.T) {
	ledger, config := nativeLedger(t)
	ctx := t.Context()
	first, second := testEnvelope(), testEnvelope()
	for ledger.partition(second.ID) != ledger.partition(first.ID) {
		second = testEnvelope()
	}
	one, err := ledger.Append(ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	if replay, err := ledger.Append(ctx, first); err != nil || replay != one {
		t.Fatal("receipt replay changed", err)
	}
	if _, err := ledger.Append(ctx, second); err != nil {
		t.Fatal(err)
	}
	// An older event may occupy another transport slot, but remains one receipt.
	if replay, err := ledger.Append(ctx, first); err != nil || replay != one {
		t.Fatal("older receipt replay changed", err)
	}
	heads, _, err := ledger.Heads(ctx)
	if err != nil {
		t.Fatal(err)
	}
	before, err := ledger.Summary(ctx, heads)
	if err != nil || before.Count != 2 {
		t.Fatal("duplicate WAL slot changed event count", before, err)
	}
	changed := first
	changed.Ciphertext = append([]byte(nil), first.Ciphertext...)
	changed.Ciphertext[0] = 1
	if _, err := ledger.Append(ctx, changed); !errors.Is(err, ErrConflict) {
		t.Fatal("event UUID overwritten", err)
	}
	cut, err := ledger.CloseEpoch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if current, err := ledger.ClosedCut(ctx); err != nil || current.Digest != cut.Digest {
		t.Fatal("closed cut not anchored in catalogue", err)
	}
	if _, err := ledger.Append(ctx, testEnvelope()); !errors.Is(err, ErrFenced) {
		t.Fatal("closed epoch acknowledged new event", err)
	}
	for partition, head := range cut.Heads {
		stale := head
		stale.Phase = "OPEN"
		stale.Sequence++
		raw, _ := json.Marshal(stale)
		if _, err := ledger.objects.put(ctx, headKey(partition), raw, `"pre-close-token"`, false); !errors.Is(err, ErrPrecondition) {
			t.Fatal("stale head write passed closure", err)
		}
	}
	if err := ledger.OpenEpoch(ctx, "backup"); err != nil {
		t.Fatal(err)
	}
	if err := ledger.OpenEpoch(ctx, "backup"); err != nil {
		t.Fatal("lost open reply could not be retried", err)
	}
	if _, err := ledger.Append(ctx, testEnvelope()); !errors.Is(err, ErrFenced) {
		t.Fatal("old site/epoch writer survived switch", err)
	}
	nextConfig := config
	nextConfig.Epoch++
	nextConfig.Site = "backup"
	next, err := New(nextConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	if _, err := next.Append(ctx, testEnvelope()); err != nil {
		t.Fatal("new site could not append", err)
	}
	heads, _, err = next.Heads(ctx)
	if err != nil {
		t.Fatal(err)
	}
	after, err := next.Summary(ctx, heads)
	if err != nil || after.Count != 3 || after.Digest == before.Digest {
		t.Fatal("epoch switch lost prior history", after, err)
	}
	if err := next.VerifySnapshot(ctx, before); !errors.Is(err, ErrCorrupt) {
		t.Fatal("matching old data snapshots accepted", err)
	}
	if err := next.VerifySnapshot(ctx, after); err != nil {
		t.Fatal(err)
	}
	if raw, err := next.Read(ctx, one); err != nil || wire.HexHash(raw) != one.Reference {
		t.Fatal("prior encrypted bytes lost", err)
	}
}

func TestNativeMissingAuthorityAndUncommittedLeavesCannotBecomeHistory(t *testing.T) {
	ledger, _ := nativeLedger(t)
	ctx := t.Context()
	event := testEnvelope()
	raw, _ := event.Encode()
	if err := ledger.objects.immutable(ctx, envelopeKey(event.ID), raw); err != nil {
		t.Fatal(err)
	}
	heads, _, err := ledger.Heads(ctx)
	if err != nil {
		t.Fatal(err)
	}
	summary, err := ledger.Summary(ctx, heads)
	if err != nil || summary.Count != 0 || summary.Digest != wire.HexHash(nil) {
		t.Fatal("orphan payload manufactured a receipt", summary, err)
	}
	if _, err := ledger.Append(ctx, event); err != nil {
		t.Fatal(err)
	}
	// No implicit genesis when the independently committed catalogue disappears.
	if _, err := ledger.objects.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(ledger.config.Bucket), Key: aws.String(ledger.objects.prefix + "control/catalogue")}); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Ready(ctx); !errors.Is(err, ErrMissing) {
		t.Fatal("lost catalogue treated as healthy", err)
	}
	if err := ledger.Initialize(ctx); err == nil {
		t.Fatal("active heads reinterpreted as genesis")
	}
}

func TestWitnessConfigurationRejectsUnsafeOrigins(t *testing.T) {
	base := Config{Endpoint: "https://s3.example.test", Region: "ru-1", Bucket: "fixture-bucket", CredentialsFile: "/private/credentials", LedgerID: uuid.NewString(), Site: "primary", Epoch: 1, Partitions: 256}
	if err := base.validate(); err != nil {
		t.Fatal(err)
	}
	for _, endpoint := range []string{"http://s3.example.test", "https://user:pass@s3.example.test", "https://s3.example.test/path", "https://s3.example.test?query=1"} {
		config := base
		config.Endpoint = endpoint
		if config.validate() == nil {
			t.Fatal("unsafe origin accepted", endpoint)
		}
	}
	config := base
	config.Endpoint = "http://127.0.0.1:9000"
	config.Development = true
	if config.validate() != nil {
		t.Fatal("explicit loopback fixture rejected")
	}
	config.Endpoint = "http://localhost:9000"
	if config.validate() == nil {
		t.Fatal("development flag allowed a DNS HTTP origin")
	}
}
