//go:build integration

package journal

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
	"memoryplanet/platform/testkit"
	"memoryplanet/privacy-journal/internal/witness"
)

func independentLedger(t *testing.T) (*witness.Ledger, witness.Config) {
	t.Helper()
	raw, err := os.ReadFile(os.Getenv("MP_TEST_WITNESS_STORE"))
	if err != nil {
		t.Fatal("isolated conditional S3 fixture required")
	}
	var store struct {
		Endpoint, Region, Bucket string
		AccessKey                string `json:"access_key"`
		SecretKey                string `json:"secret_key"`
	}
	if json.Unmarshal(raw, &store) != nil {
		t.Fatal("invalid S3 fixture metadata")
	}
	bucket := store.Bucket + "-" + uuid.NewString()[:8]
	client := s3.NewFromConfig(aws.Config{Region: store.Region, Credentials: credentials.NewStaticCredentialsProvider(store.AccessKey, store.SecretKey, "")}, func(o *s3.Options) { o.BaseEndpoint = aws.String(store.Endpoint); o.UsePathStyle = true })
	if _, err := client.CreateBucket(t.Context(), &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal("create isolated journal witness bucket", err)
	}
	file := filepath.Join(t.TempDir(), "witness-credentials.json")
	keys, _ := json.Marshal(map[string]string{"access_key": store.AccessKey, "secret_key": store.SecretKey})
	if err := os.WriteFile(file, keys, 0600); err != nil {
		t.Fatal(err)
	}
	config := witness.Config{Endpoint: store.Endpoint, Region: store.Region, Bucket: bucket, CredentialsFile: file, Development: true, PathStyle: true, LedgerID: uuid.NewString(), Site: "local", Epoch: 1, Partitions: 4}
	ledger, err := witness.New(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.Initialize(t.Context()); err != nil {
		ledger.Close()
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	return ledger, config
}

func TestNativeAttestedCoordinatorRejectsCoherentRollback(t *testing.T) {
	ca := testkit.CA(t)
	first, second := disk(t, ca, "ru-6", ""), disk(t, ca, "ru-1", "")
	ledger, config := independentLedger(t)
	data := replicated(t, ca, first, second)
	backend := NewAttested(data, ledger)
	defer backend.Close()
	if err := backend.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	a, b, c := fixture(), fixture(), fixture()
	for _, event := range []Envelope{a, b} {
		if _, err := backend.Append(t.Context(), event); err != nil {
			t.Fatal(err)
		}
	}
	historical, err := readAttestedFirstPage(t, backend, t.Context(), 1)
	if err != nil || historical.Count != 2 || historical.NextCursor == nil {
		t.Fatal("two-entry independent certificate missing", err)
	}
	if _, err := backend.Append(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	current, err := readAttestedFirstPage(t, backend, t.Context(), 1)
	if err != nil || current.Count != 3 || current.NextCursor == nil {
		t.Fatal("fresh walk reused historical certificate", err)
	}
	// A new coordinator can continue the immutable checked snapshot. Its proof
	// lives in independent S3 rather than volatile coordinator memory.
	nextLedger, err := witness.New(config)
	if err != nil {
		t.Fatal(err)
	}
	restarted := NewAttested(data, nextLedger)
	defer restarted.Close()
	continued, err := restarted.Page(t.Context(), *historical.NextCursor, 1)
	if err != nil || continued.Count != 2 || continued.SnapshotID != historical.SnapshotID {
		t.Fatal("checked continuation lost after restart", err)
	}
	// Both restored volumes agree with one another and even with a previously
	// valid certificate. Neither is allowed to define the latest history.
	olderFirst, olderSecond := disk(t, ca, "ru-6", ""), disk(t, ca, "ru-1", "")
	for _, event := range []Envelope{a, b} {
		for _, peer := range []*diskReplica{olderFirst, olderSecond} {
			if _, err := peer.store.Append(event); err != nil {
				t.Fatal(err)
			}
		}
	}
	older := replicated(t, ca, olderFirst, olderSecond)
	rolledBackLedger, err := witness.New(config)
	if err != nil {
		t.Fatal(err)
	}
	restored := NewAttested(older, rolledBackLedger)
	defer restored.Close()
	if err := restored.Ready(t.Context()); err == nil {
		t.Fatal("matching rolled-back pair passed initial check")
	}
	if _, err := restored.Page(t.Context(), "", 1); err == nil {
		t.Fatal("old S3 certificate bypassed fresh root verification")
	}
	if receipt, err := restored.Append(t.Context(), fixture()); err == nil || receipt != (Receipt{}) {
		t.Fatal("incomplete restored history accepted new writes")
	}
	// Seal the actual S3 epoch and exercise the real three-branch ACK path.
	if _, err := ledger.CloseEpoch(t.Context()); err != nil {
		t.Fatal(err)
	}
	if receipt, err := backend.Append(t.Context(), fixture()); err == nil || receipt != (Receipt{}) {
		t.Fatal("sealed independent history still acknowledged a write")
	}
	if err := backend.Ready(context.Background()); err == nil {
		t.Fatal("closed witness left writer ready")
	}
}
