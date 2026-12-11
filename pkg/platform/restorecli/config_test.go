package restorecli

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/securetoken"
)

func TestRestoreConfigAcceptsPostgresURLDialectsAndKeepsOwnerBinding(t *testing.T) {
	config := Config{Target: recovery.RestoreTarget{ID: uuid.NewString(), Epoch: uuid.NewString(), Owner: "identity", SourceDatabase: "mp_identity", TargetDatabase: "mp_identity_restore", DatabaseID: uuid.NewString(), Snapshot: recovery.Fence{SetID: uuid.NewString(), Epoch: 1}},
		JournalURL: "https://journal.example.test", Keys: map[string]securetoken.Keyring{"identity": {Current: "fixture", Keys: map[string][]byte{"fixture": make([]byte, 32)}}}}
	path := filepath.Join(t.TempDir(), "restore.json")
	for _, scheme := range []string{"postgres", "postgresql", "mysql"} {
		for _, role := range []string{"mp_identity_migration", "mp_memories_migration"} {
			config.DSN = fmt.Sprintf("%s://%s:fixture-only@127.0.0.1/mp_identity_restore?sslmode=verify-full", scheme, role)
			raw, err := json.Marshal(config)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, raw, 0600); err != nil {
				t.Fatal(err)
			}
			_, err = load(path, "identity")
			valid := (scheme == "postgres" || scheme == "postgresql") && role == "mp_identity_migration"
			if (err == nil) != valid {
				t.Fatalf("scheme=%s role=%s valid=%v: %v", scheme, role, valid, err)
			}
		}
	}
}

func TestRestoreConfigRejectsInsecureOrOverriddenDatabase(t *testing.T) {
	config := Config{
		Target: recovery.RestoreTarget{
			ID: uuid.NewString(), Epoch: uuid.NewString(), Owner: "identity",
			SourceDatabase: "mp_identity", TargetDatabase: "mp_identity_restore",
			DatabaseID: uuid.NewString(), Snapshot: recovery.Fence{SetID: uuid.NewString(), Epoch: 1},
		},
		JournalURL: "https://journal.example.test",
		Keys: map[string]securetoken.Keyring{
			"identity": {Current: "fixture", Keys: map[string][]byte{"fixture": make([]byte, 32)}},
		},
	}
	path := filepath.Join(t.TempDir(), "restore.json")
	for _, options := range []string{
		"sslmode=disable",
		"sslmode=prefer",
		"sslmode=require",
		"sslmode=verify-ca",
		"sslmode=verify-full&dbname=wrong_database",
	} {
		t.Run(options, func(t *testing.T) {
			config.DSN = "postgresql://mp_identity_migration:fixture-only@db.example.test/mp_identity_restore?" + options
			raw, err := json.Marshal(config)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, raw, 0600); err != nil {
				t.Fatal(err)
			}
			if _, err = load(path, "identity"); err == nil {
				t.Fatal("invalid restore connection accepted")
			}
		})
	}
}
