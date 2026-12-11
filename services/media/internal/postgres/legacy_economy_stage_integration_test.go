//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/attachments"
	wire "memoryplanet/contracts/economy"
	"memoryplanet/media/internal/economy"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/storage"
	"memoryplanet/media/internal/storagestage"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func TestStageLegacyMediaRefusesAnUnsettledOriginalRemoval(t *testing.T) {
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
}
