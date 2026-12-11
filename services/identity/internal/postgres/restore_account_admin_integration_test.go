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

func TestRestoreAccountAdministrationKeepsDecisionsAndRejectsUnreconciledReceipts(t *testing.T) {
	for _, oldReceipt := range []bool{false, true} {
		name := "accepted command"
		if oldReceipt {
			name = "old target epoch"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			db := testkit.OwnedDatabase(t, "identity")
			if err := migrations.Apply(ctx, db.MigrationDSN); err != nil {
				t.Fatal(err)
			}
			conn, target := testkit.ClosedRestore(t, db, "identity")
			actor, id, targetID := uuid.NewString(), uuid.NewString(), uuid.NewString()
			command := wire.Command{ActorID: actor, SessionID: uuid.NewString(), AuthVersion: 1, Action: "account.block", TargetID: targetID,
				RouteScope: "PUT /api/v1/admin/users/" + targetID + "/block", IdempotencyKey: uuid.NewString(), ExpectedVersion: 1,
				Change: wire.Change{Blocked: true, Reason: "Accepted restore fixture"}}
			requestHash := sha256.Sum256([]byte("accepted account request"))
			command.RequestHash = requestHash[:]
			key := sha256.Sum256([]byte(command.IdempotencyKey))
			raw, err := json.Marshal(command)
			if err != nil {
				t.Fatal(err)
			}
			binding := command
			binding.SessionID = ""
			binding.AuthVersion = 0
			canonical, err := json.Marshal(binding)
			if err != nil {
				t.Fatal(err)
			}
			hash := sha256.Sum256(canonical)
			run := func(fn func(pgx.Tx) error) error { return recovery.InRestoreTx(ctx, conn, target, fn) }
			if err := run(func(tx pgx.Tx) error {
				if _, err := tx.Exec(ctx, `INSERT INTO app.users(id,email_normalized,handle,display_name,state) VALUES($1,'restore@example.test','restore_admin','Restore','ACTIVE')`, actor); err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, `INSERT INTO app.admin_commands(id,actor_id,session_id,route_scope,key_hash,request_hash,binding_hash,action,target_id,expected_version,parameters)
                    VALUES($1,$2,$3,$4,$5,$6,$7,'account.block',$8,1,$9)`, id, actor, command.SessionID, command.RouteScope, key[:], requestHash[:], hash[:], targetID, raw); err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, `INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key,state,attempt_count,lease_token,lease_until)
                    VALUES($1,'ADMIN_ACCOUNT','admin_command',$2,'fixture-before-restore','RUNNING',1,gen_random_uuid(),now()+interval '1 hour')`, actor, id); err != nil {
					return err
				}
				if oldReceipt {
					_, err := tx.Exec(ctx, `INSERT INTO app.admin_target_receipts(id,actor_id,target_id,binding_hash,recovery_epoch,error_code)
                        VALUES($1,$2,$3,$4,$5,'resource_not_found')`, id, actor, targetID, hash[:], db.RecoveryEpoch)
					return err
				}
				return nil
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
			err = run(func(tx pgx.Tx) error { _, err := postgres.ReconcileRestoreRuntime(ctx, tx); return err })
			if oldReceipt {
				if err == nil || !strings.Contains(err.Error(), "unsupported or incomplete identity recovery work") {
					t.Fatal("unverified target receipt epoch was not rejected by recovery preflight", err)
				}
				if err := run(func(tx pgx.Tx) error {
					var original bool
					if err := tx.QueryRow(ctx, `SELECT state='RUNNING' AND lease_token IS NOT NULL FROM app.jobs WHERE aggregate_id=$1`, id).Scan(&original); err != nil {
						return err
					}
					if !original {
						t.Fatal("failed preflight partially rearmed work")
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := run(func(tx pgx.Tx) error {
				result, err := postgres.ReconcileRestoreRuntime(ctx, tx)
				if err != nil {
					return err
				}
				if !result.Reconciled {
					t.Fatal("repeat lost restore receipt")
				}
				var valid bool
				if err := tx.QueryRow(ctx, `SELECT count(*)=1 AND bool_and(kind='ADMIN_ACCOUNT' AND state='PENDING' AND owner_id=$2 AND attempt_count=0 AND lease_token IS NULL)
                    FROM app.jobs WHERE aggregate_id=$1 AND state='PENDING'`, id, actor).Scan(&valid); err != nil {
					return err
				}
				if !valid {
					t.Fatal("account admission was not rearmed exactly once")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
