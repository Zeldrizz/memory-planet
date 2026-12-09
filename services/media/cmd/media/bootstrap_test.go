package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"memoryplanet/platform/shards"
)

func TestShardCommandsDoNotFallThroughToApplicationStartup(t *testing.T) {
	for _, args := range [][]string{{"initialize-shard"}, {"initialize-quota-policy", "unexpected"}, {"initialize-quota-coordinator", "unexpected"}, {"initialize-runtime", "unexpected"}, {"initialize-archive-capacity"}, {"initialize-archive-capacity", "0"}, {"initialize-archive-capacity", "-1"}, {"initialize-archive-capacity", "9223372036854775808"}, {"initialize-archive-capacity", "not-bytes"}} {
		if handled, err := shardCommand(t.Context(), args); !handled || err == nil {
			t.Fatal(args, handled, err)
		}
	}
	for _, args := range [][]string{nil, {"control-worker"}, {"probe", "ready"}} {
		if handled, err := shardCommand(t.Context(), args); handled || err != nil {
			t.Fatal(args, handled, err)
		}
	}
}
func TestArchiveBootstrapRejectsWrongServiceEpochAndMissingControlBeforeConnection(t *testing.T) {
	for _, scenario := range []string{"wrong-service", "wrong-epoch", "missing-control"} {
		t.Run(scenario, func(t *testing.T) {
			spec := shards.Spec{Format: 1, MapVersion: 1, Service: "media", RecoveryEpoch: uuid.NewString(), ControlShard: "shard-a",
				Shards: []shards.Endpoint{{ID: "shard-a", DSNFile: "never-read.dsn"}}, Placements: []shards.Placement{{First: 0, Last: 4095, ShardID: "shard-a", Generation: 1}}}
			t.Setenv("MP_RECOVERY_EPOCH", spec.RecoveryEpoch)
			if scenario == "wrong-service" {
				spec.Service = "memories"
			}
			if scenario == "wrong-epoch" {
				spec.RecoveryEpoch = uuid.NewString()
			}
			if scenario == "missing-control" {
				spec.ControlShard = ""
			}
			raw, err := json.Marshal(spec)
			if err != nil {
				t.Fatal(err)
			}
			file := filepath.Join(t.TempDir(), "migration-catalogue.json")
			if err := os.WriteFile(file, raw, 0600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("MP_MIGRATION_SHARD_CATALOG_FILE", file)
			for _, args := range [][]string{{"initialize-archive-capacity", "512"}, {"initialize-quota-policy"}, {"initialize-quota-coordinator"}, {"initialize-runtime"}} {
				handled, err := shardCommand(context.Background(), args)
				want := "Media migration catalogue lineage mismatch"
				if scenario == "missing-control" {
					want = "explicit Media control primary required"
				}
				if !handled || err == nil || err.Error() != want {
					t.Fatal("wrong lineage reached credentials", args, handled, err)
				}
			}
		})
	}
}
