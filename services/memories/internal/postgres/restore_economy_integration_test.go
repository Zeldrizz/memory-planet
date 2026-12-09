//go:build integration

package postgres_test

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"memoryplanet/contracts/attachments"
	"memoryplanet/contracts/economy"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/memories/migrations"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/testkit"
)

func TestRestoreEconomyRetainsPhysicalIdentityAndUndeliveredClosure(t *testing.T) {
	for _, test := range []struct {
		name, code        string
		delivered, legacy bool
	}{
		{"delivered_success", "", true, false},
		{"delivered_rejection", "resource_not_found", true, false},
		{"undelivered_closure", "state_conflict", false, false},
		{"legacy_normalized_failure", "", true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := t.Context()
			db := testkit.OwnedDatabase(t, "memories")
			if err := migrations.Apply(ctx, db.MigrationDSN); err != nil {
				t.Fatal(err)
			}
			conn, target := testkit.ClosedRestore(t, db, "memories")
			manifest := testkit.PrivacyManifest(t)
			if err := recovery.StartReplay(ctx, conn, target, manifest); err != nil {
				t.Fatal(err)
			}
			if err := recovery.FinishReplay(ctx, conn, target, manifest); err != nil {
				t.Fatal(err)
			}
			owner, category, memory, asset, upload := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
			admission := economy.Admission{ID: uuid.NewString(), ManifestID: uuid.NewString(), VariantID: uuid.NewString(), Version: 1, Fence: attachments.Fence{
				OwnerID: owner, MemoryID: memory, AssetID: asset, UploadID: upload, OwnerGeneration: 1, MemoryGeneration: 1, AssetGeneration: 1, RecoveryEpoch: db.RecoveryEpoch,
			}}
			apply := func(fn func(pgx.Tx) error) {
				t.Helper()
				if err := recovery.InRestoreTx(ctx, conn, target, fn); err != nil {
					t.Fatal(err)
				}
			}
			var resolution wire.EconomyResolution
			apply(func(tx pgx.Tx) error {
				stamp, err := recovery.CurrentStamp(ctx, tx)
				if err != nil {
					return err
				}
				resolution = wire.EconomyResolution{EconomyAdmission: wire.EconomyAdmission{Stamp: stamp, Admission: admission}, Delivered: test.delivered, Receipt: economyReceipt(admission, test.code)}
				for _, step := range []struct {
					sql  string
					args []any
				}{
					{`INSERT INTO app.subjects(id,state,generation,version) VALUES($1,'ACTIVE',1,1)`, []any{owner}},
					{`INSERT INTO app.access_categories(id,owner_id,name,normalized_name) VALUES($1,$2,'Private','private')`, []any{category, owner}},
					{`INSERT INTO app.memories(id,owner_id,access_category_id,title) VALUES($1,$2,$3,'Retained memory')`, []any{memory, owner, category}},
					{`INSERT INTO app.attachment_slots(id,owner_id,memory_id,upload_session_id,state,kind,display_name,position,memory_generation,owner_generation)
                      VALUES($1,$2,$3,$4,'READY','IMAGE','source',0,1,1)`, []any{asset, owner, memory, upload}},
					{`INSERT INTO app.economy_commands(id,asset_id,owner_id,admission,admission_hash) VALUES($1,$2,$3,$4,$5)`, []any{admission.ID, asset, owner, admission, resolution.Hash()}},
					{`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key,max_attempts)
                      VALUES($1,'ECONOMY_COMMAND','economy_command',$2,$3,2147483647)`, []any{owner, admission.ID, "economy-command:" + admission.ID}},
				} {
					if _, err = tx.Exec(ctx, step.sql, step.args...); err != nil {
						return err
					}
				}
				if test.legacy {
					_, err = tx.Exec(ctx, `UPDATE app.economy_commands SET state='FAILED',receipt=$2,receipt_source='LEGACY',completed_at=now() WHERE id=$1`, admission.ID, economyReceipt(admission, "state_conflict"))
				}
				return err
			})
			if test.legacy {
				changed := resolution
				changed.Delivered = false
				changed.Receipt = economyReceipt(admission, "state_conflict")
				if err := recovery.InRestoreTx(ctx, conn, target, func(tx pgx.Tx) error { return postgres.ApplyRestoreEconomy(ctx, tx, changed) }); err == nil {
					t.Fatal("legacy result guessed without physical evidence")
				}
			}
			for range 2 {
				apply(func(tx pgx.Tx) error { return postgres.ApplyRestoreEconomy(ctx, tx, resolution) })
			}
			changed := resolution
			changed.Receipt.ErrorCode = "state_conflict"
			if test.code == "state_conflict" {
				changed.Delivered = true
			}
			if err := recovery.InRestoreTx(ctx, conn, target, func(tx pgx.Tx) error { return postgres.ApplyRestoreEconomy(ctx, tx, changed) }); err == nil {
				t.Fatal("restore receipt changed under same operation")
			}
			apply(func(tx pgx.Tx) error {
				if err := postgres.VerifyRestoreEconomy(ctx, tx, resolution.Stamp); err != nil {
					return err
				}
				var physical []byte
				var source, code string
				var version int64
				if err := tx.QueryRow(ctx, `SELECT e.receipt_source,e.physical_receipt,coalesce(e.receipt->>'error_code',''),a.version FROM app.economy_commands e JOIN app.attachment_slots a ON a.id=e.asset_id WHERE e.id=$1`, admission.ID).Scan(&source, &physical, &code, &version); err != nil {
					return err
				}
				wantCode, wantVersion := test.code, int64(1)
				if test.delivered && test.code == "" && !test.legacy {
					wantVersion++
				}
				if test.legacy {
					wantCode = "state_conflict"
				}
				if code != wantCode || version != wantVersion {
					t.Fatal("logical outcome/version changed", code, version)
				}
				if test.delivered {
					var got economy.Receipt
					if source != "PHYSICAL" || json.Unmarshal(physical, &got) != nil || got != resolution.Receipt {
						t.Fatal("original physical receipt lost", source, string(physical))
					}
				} else if source != "RECOVERY_UNDELIVERED" || len(physical) != 0 {
					t.Fatal("undelivered closure became physical evidence", source, string(physical))
				}
				return nil
			})
		})
	}
}
