package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"memoryplanet/media/internal/replication"
	"memoryplanet/media/internal/s3store"
)

func TestReplicationConfiguration(t *testing.T) {
	source := s3store.Config{S3Endpoint: "https://s3.ru-6.storage.selcloud.ru", S3Region: "ru-6", S3Bucket: "example-media", S3AccessKey: "source"}
	target := replication.Target{ID: uuid.NewString(), Epoch: uuid.NewString(), SourceBucket: source.S3Bucket, Bucket: "example-replica"}
	value := map[string]any{"target": target, "copy_timeout": "1h", "store": map[string]any{"endpoint": "https://s3.ru-1.storage.selcloud.ru", "region": "ru-1", "bucket": target.Bucket, "access_key": "independent", "secret_key": "private-test-key"}}
	directory := t.TempDir()
	path := filepath.Join(directory, "replication.json")
	write := func(v any) {
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(value)
	if cfg, err := LoadReplication(path, source, target.Epoch); err != nil || cfg.Target != target {
		t.Fatal(cfg, err)
	}
	value["store"].(map[string]any)["access_key"] = "source"
	write(value)
	if _, err := LoadReplication(path, source, target.Epoch); err == nil {
		t.Fatal("source key reused in independent store")
	}
	value["store"].(map[string]any)["access_key"] = "independent"
	value["store"].(map[string]any)["endpoint"] = "http://s3.ru-1.storage.selcloud.ru"
	write(value)
	if _, err := LoadReplication(path, source, target.Epoch); err == nil {
		t.Fatal("cleartext replica store accepted")
	}
	raw, _ := json.Marshal(target)
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadReplicationTarget(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadReplicationTarget(path); err == nil {
		t.Fatal("world readable configuration accepted")
	}
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(`{"id":"a","id":"b"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadReplicationTarget(path); err == nil {
		t.Fatal("duplicate configuration accepted")
	}
	projected := filepath.Join(directory, "projected")
	data := filepath.Join(projected, "..version")
	if err := os.MkdirAll(data, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(data, "target.json"), raw, 0440); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("..version", filepath.Join(projected, "..data")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("..data/target.json", filepath.Join(projected, "target.json")); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadReplicationTarget(filepath.Join(projected, "target.json")); err != nil {
		t.Fatal("Kubernetes Secret projection refused", err)
	}
	external := filepath.Join(directory, "outside.json")
	if err := os.WriteFile(external, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(projected, "..data")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(directory, filepath.Join(projected, "..data")); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadReplicationTarget(filepath.Join(projected, "target.json")); err == nil {
		t.Fatal("escaping projection symlink accepted")
	}
}
