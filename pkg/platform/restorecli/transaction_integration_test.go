//go:build integration

package restorecli_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/migrations"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restorecli"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/testkit"
)

func TestRestoreTransactionUsesDedicatedTLS(t *testing.T) {
	ctx := t.Context()
	db := testkit.OwnedDatabase(t, "identity")
	if err := migrations.Apply(ctx, db.MigrationDSN, "identity", []migrations.Migration{
		{Name: "000001_barrier.sql", SQL: recovery.Schema},
		{Name: "000002_restore.sql", SQL: recovery.RestoreSchema},
		{Name: "000003_history.sql", SQL: recovery.RestoreHistorySchema},
	}); err != nil {
		t.Fatal(err)
	}
	_, target := testkit.ClosedRestore(t, db, "identity")
	config := restorecli.Config{
		Target: target, DSN: db.MigrationDSN, JournalURL: "https://journal.example.test",
		Keys: map[string]securetoken.Keyring{
			"identity": {Current: "fixture", Keys: map[string][]byte{"fixture": bytes.Repeat([]byte{0x41}, 32)}},
		},
	}
	raw, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "restore.json")
	if err = os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	err = restorecli.Transaction(ctx, path, "identity", func(tx pgx.Tx, read recovery.RestoreTarget) error {
		if read != target {
			t.Fatal("different recovery target")
		}
		var user, role string
		if err := tx.QueryRow(ctx, "SELECT session_user,current_user").Scan(&user, &role); err != nil {
			return err
		}
		if user != "mp_identity_migration" || role != "mp_identity_owner" {
			t.Fatal("restore requires the dedicated migration login and owned role")
		}
		// PostgreSQL exposes the backend's TLS fields to its login role.
		if _, err := tx.Exec(ctx, "SET LOCAL ROLE NONE"); err != nil {
			return err
		}
		var version string
		if err := tx.QueryRow(ctx, `SELECT version FROM pg_stat_ssl
			WHERE pid=pg_backend_pid() AND ssl`).Scan(&version); err != nil {
			return err
		}
		if version != "TLSv1.3" {
			t.Fatal("restore connection requires TLS 1.3")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
