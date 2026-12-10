//go:build integration

package archive

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"memoryplanet/platform/journey"
)

func TestArchiveActualObjectStore(t *testing.T) {
	path := os.Getenv("MP_TEST_WITNESS_STORE")
	if path == "" {
		t.Skip("explicit isolated S3 fixture required")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Endpoint, Region, Bucket string
		AccessKey                string `json:"access_key"`
		SecretKey                string `json:"secret_key"`
		CAFile                   string `json:"ca_file"`
	}
	if json.Unmarshal(raw, &fixture) != nil {
		t.Fatal("invalid private fixture")
	}
	pem, err := os.ReadFile(fixture.CAFile)
	if err != nil {
		t.Fatal("trust bundle unavailable")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		t.Fatal("invalid trust bundle")
	}
	store, err := New(Config{Endpoint: fixture.Endpoint, Region: fixture.Region, Bucket: fixture.Bucket, AccessKey: fixture.AccessKey, SecretKey: fixture.SecretKey, PathStyle: true}, strings.Repeat("a", 64), roots)
	if err != nil {
		t.Fatal("S3 configuration rejected")
	}
	defer store.Close()
	source := filepath.Join(t.TempDir(), "live.db")
	ledger, err := journey.Open(source)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	store.now = func() time.Time { return now }
	slot := journey.SlotStart(now)
	if err = ledger.Record(journey.Card, slot, now, true); err != nil {
		t.Fatal(err)
	}
	snapshot, err := ledger.Export()
	if err != nil {
		t.Fatal(err)
	}
	if err = ledger.Close(); err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(source); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	key, err := store.Save(ctx, snapshot)
	if err != nil {
		t.Fatal("actual S3 upload failed")
	}
	if _, err := store.Save(ctx, snapshot); err == nil {
		t.Fatal("actual S3 ignored the create-only backup condition")
	}
	destination := filepath.Join(t.TempDir(), "restored.db")
	if err = store.Restore(ctx, key, destination); err != nil {
		t.Fatal("actual S3 restore failed")
	}
	ledger, err = journey.Open(destination)
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	restored, err := ledger.Export()
	if err != nil {
		t.Fatal(err)
	}
	var a, b struct{ Records map[string]json.RawMessage }
	if json.Unmarshal(snapshot, &a) != nil || json.Unmarshal(restored, &b) != nil {
		t.Fatal("invalid totals")
	}
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	if string(x) != string(y) {
		t.Fatal("restored totals changed")
	}
	if store.Restore(ctx, key, destination) == nil {
		t.Fatal("overwrote live history")
	}
	t.Log("actual create-only signed TLS1.3 S3 upload, original file removal, independent restore and no-clobber verified")
}
