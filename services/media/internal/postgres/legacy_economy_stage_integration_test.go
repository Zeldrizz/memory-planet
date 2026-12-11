//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/attachments"
	wire "memoryplanet/contracts/economy"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/media/internal/economy"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/storage"
	"memoryplanet/media/internal/storagestage"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func TestStageLegacyMediaPreservesOnlySettledOriginalRemoval(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_media")
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	catalog, err := shards.NewCatalog(shards.Spec{
		Format: 1, MapVersion: 1, Service: "media", RecoveryEpoch: fixture.Epoch, ControlShard: "shard-a",
		Shards: []shards.Endpoint{{ID: "shard-a", DSNFile: "a.dsn"}, {ID: "shard-b", DSNFile: "b.dsn"}},
		Placements: []shards.Placement{
			{First: 0, Last: 2047, ShardID: "shard-a", Generation: 1},
			{First: 2048, Last: 4095, ShardID: "shard-b", Generation: 1},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	targets := make(map[string]*pgx.Conn)
	for i, endpoint := range catalog.Endpoints() {
		dsn, db := newStorageStageDatabase(t, ctx, fixture.Nodes[i])
		if err := shards.Initialize(ctx, dsn, catalog, endpoint.ID); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(directory, endpoint.DSNFile), []byte(dsn), 0600); err != nil {
			t.Fatal(err)
		}
		mediaStageExec(t, ctx, db, "REVOKE CONNECT ON DATABASE "+pgx.Identifier{db.Config().Database}.Sanitize()+" FROM mp_media_runtime")
		targets[endpoint.ID] = db
	}
	sourceDSN, source := newStorageStageDatabase(t, ctx, fixture.Nodes[0])
	owners := make(map[string]string)
	for i := 1; i <= 32 && len(owners) < 2; i++ {
		id := fmt.Sprintf("10000000-0000-0000-0000-%012d", i)
		route, err := catalog.Owner(id)
		if err != nil {
			t.Fatal(err)
		}
		owners[route.ShardID] = id
	}
	owner, importer := owners["shard-a"], owners["shard-b"]
	if owner == "" || importer == "" {
		t.Fatal("fixture requires owners on both primaries")
	}
	entry := seedStorageStage(t, ctx, source, owner, importer)

	var original, manifest string
	if err := source.QueryRow(ctx, `SELECT original_blob_id::text,manifest_id::text FROM app.physical_assets WHERE id=$1`, entry.asset).Scan(&original, &manifest); err != nil {
		t.Fatal(err)
	}
	admission := wire.Admission{
		ID: uuid.NewString(), ManifestID: manifest, VariantID: entry.variant, Version: 1,
		Fence: attachments.Fence{AssetID: entry.asset, UploadID: entry.upload, MemoryID: entry.memory,
			OwnerID: owner, OwnerGeneration: 1, AssetGeneration: 1, MemoryGeneration: 1, RecoveryEpoch: entry.epoch},
	}
	hash, digest := economy.Hash(admission)
	mediaStageExec(t, ctx, source, `INSERT INTO app.economy_commands(id,owner_id,admission_hash,receipt,recovery_epoch)
		VALUES($1,$2,$3,$4,$5)`, admission.ID, owner, hash, wire.Receipt{ID: admission.ID, AdmissionHash: digest}, entry.epoch)
	mediaStageExec(t, ctx, source, `INSERT INTO app.economy_requests(id,owner_id,asset_id,admission,admission_hash,variant_id,
		original_blob_id,manifest_id,generation,memory_generation,owner_generation,recovery_epoch,state)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,1,1,1,$9,'APPLIED')`, admission.ID, owner, entry.asset, admission, hash, entry.variant, original, manifest, entry.epoch)
	mediaStageExec(t, ctx, source, `UPDATE app.physical_assets SET original_available=false,source_quality='OPTIMIZED' WHERE id=$1`, entry.asset)
	claim := storage.DeleteClaim{OwnerID: owner, BlobID: original, Token: uuid.NewString(), Key: "fixture/original", Epoch: entry.epoch, Bytes: 70}
	mediaStageExec(t, ctx, source, `UPDATE app.blob_objects SET state='DELETE_CLAIMED',retirement_id=$2,delete_claim=$3 WHERE id=$1`, original, admission.ID, claim.Token)
	originalStore := postgres.Store{Pool: source, Epoch: entry.epoch}
	if _, required, err := originalStore.RetainedForDeletion(ctx, claim); !required || fault.Code(err) != "state_conflict" {
		t.Fatal("source must require the journal receipt for the original", required, err)
	}
	set := recovery.Fence{SetID: uuid.NewString(), Epoch: 1}
	if _, err := recovery.Change(ctx, source, set, true); err != nil {
		t.Fatal(err)
	}
	if _, err := storagestage.Copy(ctx, sourceDSN, set.SetID, catalog, directory); !errors.Is(err, storagestage.ErrPendingRemoval) {
		t.Fatal("staging accepted an original still awaiting protected removal", err)
	}
	for _, target := range targets {
		var empty bool
		if err := target.QueryRow(ctx, `SELECT NOT EXISTS(SELECT FROM app.storage_accounts)
			AND NOT EXISTS(SELECT FROM app.blob_objects)`).Scan(&empty); err != nil || !empty {
			t.Fatal("refusal left partial storage data in a target", err)
		}
	}

	if _, err := recovery.Change(ctx, source, set, false); err != nil {
		t.Fatal(err)
	}
	intent := uuid.NewString()
	targetsJSON, err := json.Marshal(map[string]string{
		"asset_id": entry.asset, "original_blob_id": original, "variant_id": entry.variant,
		"manifest_id": manifest, "economy_request_id": admission.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	keys := securetoken.Keyring{Current: "fixture", Keys: map[string][]byte{"fixture": bytes.Repeat([]byte{7}, 32)}}
	envelope, err := privacysink.Encrypt(keys, privacy.Intent{ID: intent, Producer: "media", OwnerID: owner,
		Generation: 1, Action: "MEDIA_ORIGINAL_PURGE", Targets: targetsJSON, CreatedAt: time.Now().UTC()})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := envelope.Encode()
	if err != nil {
		t.Fatal(err)
	}
	journalHash := privacy.HexHash(raw)
	// Model the source after a verified journal ACK and completed object purge.
	mediaStageExec(t, ctx, source, `INSERT INTO app.privacy_intents(id,owner_id,action,targets,payload_digest,envelope,envelope_hash,state,journal_reference,acknowledged_at)
		VALUES($1,$2,'MEDIA_ORIGINAL_PURGE',$3,$4,$5,$6,'DURABLE',$6,now())`, intent, owner, targetsJSON, envelope.Digest, raw, journalHash)
	mediaStageExec(t, ctx, source, `UPDATE app.economy_requests SET privacy_intent_id=$2 WHERE id=$1`, admission.ID, intent)
	mediaStageExec(t, ctx, source, `UPDATE app.blob_objects SET state='DELETED',deleted_at=now(),accounted_bytes=0 WHERE id=$1`, original)
	mediaStageExec(t, ctx, source, `UPDATE app.storage_accounts SET committed_bytes=56 WHERE owner_id=$1`, owner)
	if state, err := originalStore.PrivacyOperation(ctx, owner, intent); err != nil || state["privacy_state"] != "DURABLE" {
		t.Fatal("source privacy operation is not durable", state, err)
	}
	mediaStageExec(t, ctx, source, `UPDATE app.privacy_intents SET envelope=$2 WHERE id=$1`, intent, append(bytes.Clone(raw), '\n'))
	corrupted := recovery.Fence{SetID: uuid.NewString(), Epoch: 2}
	if _, err := recovery.Change(ctx, source, corrupted, true); err != nil {
		t.Fatal(err)
	}
	if _, err := storagestage.Copy(ctx, sourceDSN, corrupted.SetID, catalog, directory); err == nil ||
		!strings.Contains(err.Error(), "Media privacy history has no matching journal receipt") {
		t.Fatal("staging accepted a changed encrypted record", err)
	}
	if _, err := recovery.Change(ctx, source, corrupted, false); err != nil {
		t.Fatal(err)
	}
	mediaStageExec(t, ctx, source, `UPDATE app.privacy_intents SET envelope=$2 WHERE id=$1`, intent, raw)
	completed := recovery.Fence{SetID: uuid.NewString(), Epoch: 3}
	if _, err := recovery.Change(ctx, source, completed, true); err != nil {
		t.Fatal(err)
	}
	if counts, err := storagestage.Copy(ctx, sourceDSN, completed.SetID, catalog, directory); err != nil || counts["privacy_intents"] != 1 {
		t.Fatal("completed privacy operation was not staged", counts, err)
	}
	migrated := postgres.Store{Pool: targets["shard-a"], Epoch: fixture.Epoch}
	if state, err := migrated.PrivacyOperation(ctx, owner, intent); err != nil || state["privacy_state"] != "DURABLE" {
		t.Fatal("owner lost completed privacy operation", state, err)
	}
	if _, err := migrated.PrivacyOperation(ctx, importer, intent); fault.Code(err) != "resource_not_found" {
		t.Fatal("privacy operation became visible to another account", err)
	}
	var intact bool
	if err := targets["shard-a"].QueryRow(ctx, `SELECT envelope=$2 AND journal_reference=$3
		AND NOT EXISTS(SELECT FROM app.jobs WHERE aggregate_id=$1)
		FROM app.privacy_intents WHERE id=$1`, intent, raw, journalHash).Scan(&intact); err != nil || !intact {
		t.Fatal("the copy changed the stored evidence or queued historical work", err)
	}

}
