//go:build integration

package restorecli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/migrations"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restorecli"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/testkit"
)

func TestActualPagedRestoreRunnerReplaysInOrderAndRefusesChangedTail(t *testing.T) {
	ctx := t.Context()
	process := testkit.NewPrivacyProcess(t)
	endpoint := process.Endpoint
	files := process.TLS
	writer := process.Client(t, "memories")
	operator := process.Client(t, "operator")
	if initial, err := operator.WalkManifest(ctx, nil); err != nil || initial.Count != 0 {
		t.Fatal("journal fixture is not fresh", initial, err)
	}
	owner := uuid.NewString()
	events := []privacysink.Verified{
		testkit.PrivacyEvent(t, owner, "memories", "CATEGORY_PRIVATE", map[string]string{"category_id": uuid.NewString()}),
		testkit.PrivacyEvent(t, owner, "memories", "MEDIA_PURGE", map[string]string{"asset_id": uuid.NewString()}),
		testkit.PrivacyEvent(t, owner, "memories", "ACCOUNT_DELETE", map[string]string{"owner_id": owner}),
		testkit.PrivacyEvent(t, owner, "memories", "MEMORY_PURGE", map[string]string{"memory_id": uuid.NewString()}),
	}
	appendEvent := func(event privacysink.Verified) {
		t.Helper()
		receipt, err := writer.Append(ctx, event.RawEnvelope)
		if err != nil || receipt != event.Receipt {
			t.Fatal("actual producer append failed", err)
		}
	}
	for _, event := range events {
		appendEvent(event)
	}
	db := testkit.OwnedDatabase(t, "identity")
	steps := []migrations.Migration{
		{Name: "000001_barrier.sql", SQL: recovery.Schema},
		{Name: "000002_restore.sql", SQL: recovery.RestoreSchema},
		{Name: "000003_history.sql", SQL: recovery.RestoreHistorySchema},
		{Name: "000004_domain.sql", SQL: `CREATE TABLE app.effects(position bigserial PRIMARY KEY,event_id uuid NOT NULL UNIQUE,action text NOT NULL);
   CREATE TABLE app.runtime_control(singleton boolean PRIMARY KEY,restore_required boolean NOT NULL);
   INSERT INTO app.runtime_control VALUES(true,false);
   CREATE TABLE app.privacy_replays(event_id uuid PRIMARY KEY,envelope_digest text);`},
	}
	if err := migrations.Apply(ctx, db.MigrationDSN, "identity", steps); err != nil {
		t.Fatal(err)
	}
	conn, target := testkit.ClosedRestore(t, db, "identity")
	config := restorecli.Config{Target: target, DSN: db.MigrationDSN, JournalURL: endpoint, TLS: files("operator"),
		Keys: map[string]securetoken.Keyring{"memories": {Current: "test-only", Keys: map[string][]byte{"test-only": bytes.Repeat([]byte{0x41}, 32)}}}}
	raw, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "restore.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	effect := func(ctx context.Context, tx pgx.Tx, event privacysink.Verified, _ wire.Restriction) error {
		_, err := tx.Exec(ctx, "INSERT INTO app.effects(event_id,action) VALUES($1,$2)", event.Intent.ID, event.Intent.Action)
		return err
	}
	result, err := restorecli.Run(ctx, path, "identity", effect, nil)
	if err != nil {
		t.Fatal("actual paged runner failed", err)
	}
	summary, err := operator.WalkManifest(ctx, nil)
	if err != nil || result.JournalDigest != summary.Digest || result.JournalCount != 4 || result.ApplicationOpened {
		t.Fatal(result, summary, err)
	}
	if result.JournalDigest == testkit.PrivacyManifest(t, events...).Digest {
		t.Fatal("binary page root was confused with legacy JSON digest")
	}
	var actions string
	if err := conn.QueryRow(ctx, "SELECT string_agg(action,',' ORDER BY position) FROM app.effects").Scan(&actions); err != nil || actions != "ACCOUNT_DELETE,MEMORY_PURGE,MEDIA_PURGE,CATEGORY_PRIVATE" {
		t.Fatal("deletion priority changed", actions, err)
	}
	if _, err := restorecli.Run(ctx, path, "identity", effect, nil); err != nil {
		t.Fatal("same closed target did not support safe replay", err)
	}
	var count int
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM app.effects").Scan(&count); err != nil || count != 4 {
		t.Fatal("replay duplicated effects", count, err)
	}
	if recovery.Ready(ctx, conn) == nil {
		t.Fatal("replay alone opened user traffic")
	}
	fifth := testkit.PrivacyEvent(t, owner, "memories", "CATEGORY_PRIVATE", map[string]string{"category_id": uuid.NewString()})
	sixth := testkit.PrivacyEvent(t, owner, "memories", "CATEGORY_PRIVATE", map[string]string{"category_id": uuid.NewString()})
	appendEvent(fifth)
	tailChanged := false
	changingEffect := func(ctx context.Context, tx pgx.Tx, event privacysink.Verified, restriction wire.Restriction) error {
		if event.Intent.ID == fifth.Intent.ID && !tailChanged {
			appendEvent(sixth)
			tailChanged = true
		}
		return effect(ctx, tx, event, restriction)
	}
	_, err = restorecli.Run(ctx, path, "identity", changingEffect, nil)
	var failure *restorecli.Failure
	if !errors.As(err, &failure) || failure.Stage != "journal_attestation" || !strings.Contains(failure.Err.Error(), "journal changed") {
		t.Fatal("changed tail passed final attestation", err)
	}
	var verified bool
	if err := conn.QueryRow(ctx, "SELECT replay_verified_at IS NOT NULL FROM runtime.recovery_barrier WHERE singleton").Scan(&verified); err != nil || verified {
		t.Fatal("changed tail received replay attestation", verified, err)
	}
	if recovery.Ready(ctx, conn) == nil {
		t.Fatal("changed tail opened traffic")
	}
	final, err := restorecli.Run(ctx, path, "identity", effect, nil)
	if err != nil || final.JournalCount != 6 {
		t.Fatal("tail reconciliation failed", final, err)
	}
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM app.effects").Scan(&count); err != nil || count != 6 {
		t.Fatal("reconciled effects incomplete or duplicated", count, err)
	}
}
