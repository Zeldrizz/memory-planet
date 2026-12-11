//go:build integration

package witness

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
)

func nativeObjects(t *testing.T) (*objects, Config) {
	t.Helper()
	file := os.Getenv("MP_TEST_WITNESS_STORE")
	if file == "" {
		t.Fatal("isolated S3 fixture required")
	}
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal("read isolated S3 metadata")
	}
	var fixture struct {
		Endpoint, Region, Bucket string
		AccessKey                string `json:"access_key"`
		SecretKey                string `json:"secret_key"`
	}
	if json.Unmarshal(raw, &fixture) != nil {
		t.Fatal("decode isolated S3 metadata")
	}
	credentialsFile := filepath.Join(t.TempDir(), "credentials.json")
	encoded, err := json.Marshal(credentials{AccessKey: fixture.AccessKey, SecretKey: fixture.SecretKey})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(credentialsFile, encoded, 0600); err != nil {
		t.Fatal(err)
	}
	config := Config{Endpoint: fixture.Endpoint, Region: fixture.Region, Bucket: fixture.Bucket + "-" + uuid.NewString()[:8], CredentialsFile: credentialsFile, PathStyle: true, Development: true, LedgerID: uuid.NewString(), Site: "local", Epoch: 1, Partitions: 4}
	store, err := newObjects(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	if _, err := store.client.CreateBucket(t.Context(), &s3.CreateBucketInput{Bucket: aws.String(config.Bucket)}); err != nil {
		t.Fatal("create isolated S3 bucket", err)
	}
	return store, config
}

func TestNativeConditionalObjectsCannotOverwriteOrFork(t *testing.T) {
	store, _ := nativeObjects(t)
	ctx := t.Context()
	if err := store.immutable(ctx, "events/one", []byte(`{"value":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := store.immutable(ctx, "events/one", []byte(`{"value":1}`)); err != nil {
		t.Fatal("same immutable replay failed", err)
	}
	if err := store.immutable(ctx, "events/one", []byte(`{}`)); !errors.Is(err, ErrConflict) {
		t.Fatal("immutable object overwritten", err)
	}
	_, tag, err := store.get(ctx, "events/one", 4096)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.put(ctx, "missing", []byte(`{}`), tag, false); !errors.Is(err, ErrMissing) && !errors.Is(err, ErrPrecondition) {
		t.Fatal("CAS created missing authority", err)
	}
	if _, err := store.put(ctx, "head", []byte(`{"sequence":0}`), "", true); err != nil {
		t.Fatal(err)
	}
	_, original, err := store.get(ctx, "head", 4096)
	if err != nil {
		t.Fatal(err)
	}
	var results [2]error
	var group sync.WaitGroup
	for i := range results {
		group.Go(func() {
			_, results[i] = store.put(ctx, "head", []byte(`{"sequence":1,"writer":`+string(rune('0'+i))+`}`), original, false)
		})
	}
	group.Wait()
	winners := 0
	for _, err := range results {
		if err == nil {
			winners++
		} else if !errors.Is(err, ErrPrecondition) {
			t.Fatal("conditional race failed unexpectedly", err)
		}
	}
	if winners != 1 {
		t.Fatal("conditional control object forked", winners)
	}
	if _, err := store.put(ctx, "head", []byte(`{"sequence":2}`), original, false); !errors.Is(err, ErrPrecondition) {
		t.Fatal("stale control token accepted", err)
	}
	raw, current, err := store.get(ctx, "head", 4096)
	if err != nil || current == original || len(raw) == 0 {
		t.Fatal("conditional control update missing", err)
	}
}
