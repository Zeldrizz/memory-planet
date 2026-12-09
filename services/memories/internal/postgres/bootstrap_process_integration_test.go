//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func memoriesCLI(t *testing.T, environment map[string]string, args ...string) error {
	t.Helper()
	log, done := startMemoryProcess(t, environment, args...)
	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()
	select {
	case err := <-done:
		if err != nil {
			t.Log("Memories CLI rejected command", args[0], log.String())
		}
		return err
	case <-timer.C:
		t.Fatal("Memories CLI did not finish", args[0], log.String())
	}
	return context.DeadlineExceeded
}

func TestMemoriesShardBootstrapProcess(t *testing.T) {
	if os.Getenv("MP_TEST_MEMORIES_BINARY") == "" {
		t.Skip("actual Memories binary fixture required")
	}
	fixture := testkit.SQLShards(t, "mp_memories_process")
	path := memoryProcessCatalogue(t, fixture)
	environment := map[string]string{"MP_SHARD_CATALOG_FILE": path, "MP_RECOVERY_EPOCH": fixture.Epoch}
	for i, node := range fixture.Nodes {
		// Migration and initialization must work before peers, HTTP listeners,
		// application signing keys or runtime credentials have been installed.
		environment["MP_DATABASE_URL"] = node.MigrationDSN
		if err := memoriesCLI(t, environment, "migrate"); err != nil {
			t.Fatal("actual schema migration failed", err)
		}
		environment["MP_DATABASE_URL"] = node.RuntimeDSN
		if err := memoriesCLI(t, environment, "initialize-shard", node.ID); err == nil {
			t.Fatal("runtime login initialized a shard")
		}
		if i == 0 {
			proxy := testkit.CutCommitACK(t, node.MigrationDSN, "INSERT INTO runtime.shard_identity")
			proxy.Arm()
			environment["MP_DATABASE_URL"] = proxy.DSN
			if err := memoriesCLI(t, environment, "initialize-shard", node.ID); err == nil {
				t.Fatal("unknown initialization COMMIT reported success")
			}
			select {
			case <-proxy.Dropped:
			default:
				t.Fatal("actual bootstrap COMMIT response was not cut")
			}
		}
		environment["MP_DATABASE_URL"] = node.MigrationDSN
		for range 2 {
			if err := memoriesCLI(t, environment, "initialize-shard", node.ID); err != nil {
				t.Fatal("bootstrap replay failed", err)
			}
		}
		runtime, err := pgx.Connect(t.Context(), node.RuntimeDSN)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := runtime.Exec(t.Context(), `SELECT runtime.require_shard('memories',$1,$2)`, node.ID, fixture.Epoch); err != nil {
			t.Fatal("CLI did not install usable runtime lineage", err)
		}
		_ = runtime.Close(t.Context())
		admin, err := pgx.Connect(t.Context(), node.AdminDSN)
		if err != nil {
			t.Fatal(err)
		}
		var initialized bool
		err = admin.QueryRow(t.Context(), `SELECT c.recovery_epoch=$1 AND NOT c.restore_required
            AND i.service='memories' AND i.shard_id=$2 AND i.recovery_epoch=$1
            AND (SELECT count(*)=2048 AND bool_and(state='ACTIVE' AND generation=1 AND recovery_epoch=$1)
                FROM runtime.bucket_routes)
            AND (SELECT count(*)=0 FROM app.subjects)
            FROM app.runtime_control c CROSS JOIN runtime.shard_identity i
            WHERE c.singleton AND i.singleton`, fixture.Epoch, node.ID).Scan(&initialized)
		_ = admin.Close(t.Context())
		if err != nil || !initialized {
			t.Fatal("bootstrap reset or incompletely initialized its primary", initialized, err)
		}
	}
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var spec shards.Spec
	if err := json.Unmarshal(original, &spec); err != nil {
		t.Fatal(err)
	}
	spec.MapVersion = 2
	changed, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	changedPath := filepath.Join(t.TempDir(), "changed-catalogue.json")
	if err := os.WriteFile(changedPath, changed, 0600); err != nil {
		t.Fatal(err)
	}
	environment["MP_SHARD_CATALOG_FILE"] = changedPath
	if err := memoriesCLI(t, environment, "initialize-shard", "shard-b"); err == nil {
		t.Fatal("initialization CLI accepted a live map change")
	}
	environment["MP_SHARD_CATALOG_FILE"] = path
	environment["MP_RECOVERY_EPOCH"] = uuid.NewString()
	if err := memoriesCLI(t, environment, "initialize-shard", "shard-b"); err == nil {
		t.Fatal("initialization CLI accepted another epoch")
	}
	t.Log("Actual Memories CLI initialized two TLS primaries without runtime HTTP configuration; migration-role isolation, lost COMMIT response, idempotent recovery and refusal of a moved map/epoch verified")
}
