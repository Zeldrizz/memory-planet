package catalogadmin

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"memoryplanet/platform/shards"
)

func importFixture(t *testing.T, address string) (Import, shards.Spec) {
	t.Helper()
	directory := t.TempDir()
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatal(err)
	}
	dsn := "host=" + host + " port=" + port + " user=mp_discovery_migration dbname=mp_discovery password=test-only-secret sslmode=verify-full"
	for _, name := range []string{"a.dsn", "b.dsn"} {
		if err := os.WriteFile(filepath.Join(directory, name), []byte(dsn), 0600); err != nil {
			t.Fatal(err)
		}
	}
	var buffer bytes.Buffer
	z := zip.NewWriter(&buffer)
	file, err := z.Create("cities500.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(file, "public fixture\n"); err != nil {
		t.Fatal(err)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(directory, "cities.zip")
	if err := os.WriteFile(archive, buffer.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(buffer.Bytes())
	spec := shards.Spec{Format: 1, MapVersion: 1, Service: "discovery", RecoveryEpoch: "352ab470-5a3c-4010-bc47-5c4195b70cd5",
		Shards:     []shards.Endpoint{{ID: "shard-a", DSNFile: "a.dsn"}, {ID: "shard-b", DSNFile: "b.dsn"}},
		Placements: []shards.Placement{{First: 0, Last: 2047, ShardID: "shard-a", Generation: 1}, {First: 2048, Last: 4095, ShardID: "shard-b", Generation: 1}}}
	return Import{CatalogueFile: filepath.Join(directory, "catalog.json"), Epoch: spec.RecoveryEpoch, Archive: archive, SHA256: hex.EncodeToString(sum[:])}, spec
}

func TestImportRejectsLateUnsafeInputsBeforeConnectingToFirstPrimary(t *testing.T) {
	cases := []string{"missing-last-file", "wrong-last-login", "unverified-last-connection", "last-pooler", "wrong-service", "wrong-epoch", "wrong-artifact"}
	for _, name := range cases {
		t.Run(name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			var accepted atomic.Bool
			done := make(chan struct{})
			go func() {
				defer close(done)
				for {
					conn, err := listener.Accept()
					if err != nil {
						return
					}
					accepted.Store(true)
					_ = conn.Close()
				}
			}()
			t.Cleanup(func() { _ = listener.Close(); <-done })
			in, spec := importFixture(t, listener.Addr().String())
			last := filepath.Join(filepath.Dir(in.CatalogueFile), "b.dsn")
			switch name {
			case "missing-last-file":
				err = os.Remove(last)
			case "wrong-last-login":
				err = os.WriteFile(last, []byte("host=127.0.0.1 user=mp_discovery_runtime dbname=mp_discovery password=test-only-secret sslmode=verify-full"), 0600)
			case "unverified-last-connection":
				err = os.WriteFile(last, []byte("host=127.0.0.1 user=mp_discovery_migration password=test-only-secret sslmode=require"), 0600)
			case "last-pooler":
				spec.Shards[1].ConnectionMode = shards.TransactionPool
			case "wrong-service":
				spec.Service = "memories"
			case "wrong-epoch":
				in.Epoch = "5aec804e-cf97-438f-a704-569f622bddcd"
			case "wrong-artifact":
				in.SHA256 = strings.Repeat("0", 64)
			}
			if err != nil {
				t.Fatal(err)
			}
			raw, err := json.Marshal(spec)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(in.CatalogueFile, raw, 0600); err != nil {
				t.Fatal(err)
			}
			result, err := ImportShards(t.Context(), in)
			if err == nil || result.Primaries != 0 || accepted.Load() || strings.Contains(err.Error(), "test-only-secret") {
				t.Fatal("unsafe input reached a primary or exposed credentials", result, accepted.Load(), err)
			}
		})
	}
}

func TestImportRespectsCancellationBeforeOpeningConnections(t *testing.T) {
	in, spec := importFixture(t, "127.0.0.1:1")
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(in.CatalogueFile, raw, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	result, err := ImportShards(ctx, in)
	if err != context.Canceled || result.Primaries != 0 {
		t.Fatal(result, err)
	}
}
