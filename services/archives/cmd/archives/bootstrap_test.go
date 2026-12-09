package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"memoryplanet/platform/shards"
)

func TestInitializeShardDoesNotFallThrough(t *testing.T) {
	for _, args := range [][]string{{"initialize-shard"}, {"initialize-shard", "a", "extra"}} {
		if handled, err := initializeShard(t.Context(), args); !handled || err == nil {
			t.Fatal(args, handled, err)
		}
	}
	for _, args := range [][]string{nil, {"api"}, {"worker"}, {"probe", "ready"}} {
		if handled, err := initializeShard(t.Context(), args); handled || err != nil {
			t.Fatal(args, handled, err)
		}
	}
}

func TestInitializeShardRejectsWrongLineageBeforeCredentials(t *testing.T) {
	for _, scenario := range []string{"wrong-service", "wrong-epoch"} {
		t.Run(scenario, func(t *testing.T) {
			spec := shards.Spec{Format: 1, MapVersion: 1, Service: "archives", RecoveryEpoch: uuid.NewString(),
				Shards:     []shards.Endpoint{{ID: "shard-a", DSNFile: "never-read.dsn"}},
				Placements: []shards.Placement{{First: 0, Last: 4095, ShardID: "shard-a", Generation: 1}}}
			t.Setenv("MP_RECOVERY_EPOCH", spec.RecoveryEpoch)
			if scenario == "wrong-service" {
				spec.Service = "memories"
			}
			if scenario == "wrong-epoch" {
				spec.RecoveryEpoch = uuid.NewString()
			}
			raw, err := json.Marshal(spec)
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "catalogue.json")
			if err := os.WriteFile(path, raw, 0600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("MP_SHARD_CATALOG_FILE", path)
			t.Setenv("MP_DATABASE_URL", "")
			handled, err := initializeShard(context.Background(), []string{"initialize-shard", "shard-a"})
			if !handled || err == nil || err.Error() != "Archives migration catalogue lineage mismatch" {
				t.Fatal("wrong lineage reached credentials", handled, err)
			}
		})
	}
}

func TestUnknownCommandCannotStartAPI(t *testing.T) {
	old := os.Args
	t.Cleanup(func() { os.Args = old })
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, args := range [][]string{{"archives", "unknown"}, {"archives", "worker", "extra"}, {"archives", "migrate", "extra"}, {"archives", "probe"}} {
		os.Args = args
		if err := run(t.Context(), logger); err == nil || err.Error() != "unknown Archives command" {
			t.Fatal("unknown command reached runtime configuration", args, err)
		}
	}
}
