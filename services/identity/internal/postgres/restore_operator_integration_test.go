//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/identity/internal/postgres"
	"memoryplanet/identity/migrations"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/testkit"
)

func TestRestoreRuntimeRefusesUnreconciledOperatorWork(t *testing.T) {
	for _, table := range []string{"operator_role_workflows", "operator_role_receipts"} {
		t.Run(table, func(t *testing.T) {
			ctx := context.Background()
			db := testkit.OwnedDatabase(t, "identity")
			if err := migrations.Apply(ctx, db.MigrationDSN); err != nil {
				t.Fatal(err)
			}
			conn, target := testkit.ClosedRestore(t, db, "identity")
			command := wire.RoleCommand{CommandID: uuid.NewString(), OwnerID: uuid.NewString(), ExpectedVersion: 1, Action: "grant-admin", Reason: "Verified restore fixture"}
			raw, err := json.Marshal(command)
			if err != nil {
				t.Fatal(err)
			}
			binding, err := json.Marshal(map[string]any{"kind": command.Action, "owner": command.OwnerID, "reason": command.Reason, "expected_version": int64(1)})
			if err != nil {
				t.Fatal(err)
			}
			hash := sha256.Sum256(binding)
			inRestore := func(fn func(pgx.Tx) error) error { return recovery.InRestoreTx(ctx, conn, target, fn) }
			if err := inRestore(func(tx pgx.Tx) error {
				if table == "operator_role_workflows" {
					_, err := tx.Exec(ctx, `INSERT INTO app.operator_role_workflows(id,target_id,command,binding_hash,recovery_epoch)
                        VALUES($1,$2,$3,$4,$5)`, command.CommandID, command.OwnerID, raw, hash[:], db.RecoveryEpoch)
					return err
				}
				_, err := tx.Exec(ctx, `INSERT INTO app.operator_role_receipts(id,target_id,binding_hash,recovery_epoch,error_code,result)
                    VALUES($1,$2,$3,$4,'resource_not_found','{}')`, command.CommandID, command.OwnerID, hash[:], db.RecoveryEpoch)
				return err
			}); err != nil {
				t.Fatal(err)
			}
			manifest := testkit.PrivacyManifest(t)
			if err := recovery.StartReplay(ctx, conn, target, manifest); err != nil {
				t.Fatal(err)
			}
			if err := recovery.FinishReplay(ctx, conn, target, manifest); err != nil {
				t.Fatal(err)
			}
			err = inRestore(func(tx pgx.Tx) error { _, err := postgres.ReconcileRestoreRuntime(ctx, tx); return err })
			if err == nil || !strings.Contains(err.Error(), "unsupported or incomplete identity recovery work") {
				t.Fatal("operator authority silently restored", err)
			}
			if err := inRestore(func(tx pgx.Tx) error {
				var receipts int
				if err := tx.QueryRow(ctx, `SELECT count(*) FROM app.restore_runtime`).Scan(&receipts); err != nil {
					return err
				}
				if receipts != 0 {
					t.Fatal("failed reconciliation persisted success")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
