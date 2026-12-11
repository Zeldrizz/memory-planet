//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"memoryplanet/contracts/attachments"
	"memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/storagestage"
	"memoryplanet/media/internal/upload"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func TestStageLegacyMediaPreservesPhysicalAndQuotaLedgers(t *testing.T) {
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
	var legacyMultipart string
	if os.Getenv("MP_TEST_OBJECT_STORE") != "" {
		objects := inventoryObjectStore(t)
		legacyMultipart, err = objects.CreateMultipart(ctx, "fixture/pending", "application/octet-stream")
		if err != nil {
			t.Fatal(err)
		}
		for key, data := range map[string]string{"fixture/original": strings.Repeat("a", 70), "fixture/variant": strings.Repeat("b", 30)} {
			if err := objects.Put(ctx, key, "image/jpeg", strings.NewReader(data), int64(len(data))); err != nil {
				t.Fatal(err)
			}
		}
	}
	mediaStageExec(t, ctx, source, `UPDATE app.storage_accounts SET committed_bytes=99 WHERE owner_id=$1`, owner)
	wrongCut := recovery.Fence{SetID: uuid.NewString(), Epoch: 1}
	if _, err := recovery.Change(ctx, source, wrongCut, true); err != nil {
		t.Fatal(err)
	}
	if _, err := storagestage.Copy(ctx, sourceDSN, wrongCut.SetID, catalog, directory); err == nil ||
		!strings.Contains(err.Error(), "quota counters differ") {
		t.Fatal("inconsistent source quota was accepted", err)
	}
	for _, target := range targets {
		var n int
		if err := target.QueryRow(ctx, `SELECT count(*) FROM app.storage_accounts`).Scan(&n); err != nil || n != 0 {
			t.Fatal("inconsistent source changed target accounts", err)
		}
	}
	if _, err := recovery.Change(ctx, source, wrongCut, false); err != nil {
		t.Fatal(err)
	}
	mediaStageExec(t, ctx, source, `UPDATE app.storage_accounts SET committed_bytes=100 WHERE owner_id=$1`, owner)
	mediaStageExec(t, ctx, source, `UPDATE app.blob_objects SET recovery_epoch=gen_random_uuid() WHERE id=$1`, entry.variantBlob)
	wrongLineage := recovery.Fence{SetID: uuid.NewString(), Epoch: 2}
	if _, err := recovery.Change(ctx, source, wrongLineage, true); err != nil {
		t.Fatal(err)
	}
	if _, err := storagestage.Copy(ctx, sourceDSN, wrongLineage.SetID, catalog, directory); err == nil ||
		!strings.Contains(err.Error(), "live Media rows belong to a different epoch") {
		t.Fatal("staging accepted an object outside the frozen source epoch", err)
	}
	if _, err := recovery.Change(ctx, source, wrongLineage, false); err != nil {
		t.Fatal(err)
	}
	mediaStageExec(t, ctx, source, `UPDATE app.blob_objects SET recovery_epoch=$2 WHERE id=$1`, entry.variantBlob, entry.epoch)
	var expectedRevision int64
	if err := source.QueryRow(ctx, `SELECT usage_revision FROM app.storage_accounts WHERE owner_id=$1`, owner).Scan(&expectedRevision); err != nil {
		t.Fatal(err)
	}
	set := recovery.Fence{SetID: uuid.NewString(), Epoch: 3}
	if _, err := recovery.Change(ctx, source, set, true); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		counts, err := storagestage.Copy(ctx, sourceDSN, set.SetID, catalog, directory)
		if err != nil {
			t.Fatal(err)
		}
		if counts["storage_accounts"] != 2 || counts["blob_objects"] != 4 ||
			counts["physical_assets"] != 2 || counts["upload_sessions"] != 3 ||
			counts["physical_variants"] != 1 || counts["binding_receipts"] != 1 ||
			counts["import_item_budgets"] != 1 || counts["upload_parts"] != 1 || counts["upload_commands"] != 1 || counts["jobs"] != 1 || counts["job_attempts"] != 1 || counts["storage_writes"] != 1 {
			t.Fatal("missing or duplicate storage rows", counts)
		}
	}
	var pendingOK bool
	err = targets["shard-a"].QueryRow(ctx, `SELECT
		j.state='RETRY_WAIT' AND j.attempt_count=1 AND j.lease_token IS NULL
		AND a.outcome='RETRY_WAIT' AND a.finished_at IS NOT NULL
		AND w.state='UNCERTAIN' AND w.finished_at IS NOT NULL AND w.recovery_epoch=$2
		AND j.available_at=w.not_before
		FROM app.jobs j JOIN app.job_attempts a ON a.job_id=j.id JOIN app.storage_writes w ON w.job_id=j.id
		WHERE j.aggregate_id=$1`, entry.pendingUpload, entry.epoch).Scan(&pendingOK)
	if err != nil || !pendingOK {
		t.Fatal("transfer lease and its wait horizon were not preserved", err)
	}
	var files bool
	err = targets["shard-a"].QueryRow(ctx, `SELECT q.committed_bytes=100 AND q.reserved_bytes=37 AND q.usage_revision=$6
		AND q.override_bytes=500 AND a.memory_id=$2 AND a.economy_variant_id=$3 AND a.recovery_epoch=$4
		AND b.object_key='fixture/original' AND b.accounted_bytes=70 AND b.recovery_epoch=$4 AND b.sha256=$7
		AND v.blob_id=$5 AND v.bytes=30
		AND EXISTS(SELECT FROM app.binding_receipts r WHERE r.asset_id=a.id AND r.memory_id=a.memory_id AND r.owner_id=q.owner_id AND r.recovery_epoch=$4)
		AND EXISTS(SELECT FROM app.upload_sessions u WHERE u.owner_id=q.owner_id AND NOT u.reservation_settled AND u.reservation_bytes=37)
		FROM app.storage_accounts q JOIN app.physical_assets a ON a.owner_id=q.owner_id
		JOIN app.blob_objects b ON b.id=a.original_blob_id JOIN app.physical_variants v ON v.id=a.economy_variant_id
		WHERE q.owner_id=$1`, owner, entry.memory, entry.variant, fixture.Epoch, entry.variantBlob, expectedRevision, storageStageHash(strings.Repeat("a", 70))).Scan(&files)
	if err != nil || !files {
		t.Fatal("physical attachment, retained variant or ordinary quota changed", err)
	}
	verifyStagedContent(t, ctx, targets["shard-a"], entry, owner, fixture.Epoch)
	newPreparation := storageStagePreparation(entry.upload, entry.asset, entry.memory, owner, fixture.Epoch, 70, "fixture.jpg")
	store := postgres.Store{Pool: targets["shard-a"], Epoch: fixture.Epoch}
	status := identity.AccountStatus{ID: owner, State: "ACTIVE", Generation: 1, Version: 1, Provisioned: true}
	prepared, err := store.PrepareUpload(ctx, newPreparation, status)
	if err != nil || !upload.SameReceipt(newPreparation, prepared) {
		t.Fatal("staged upload reservation cannot be reused in the new epoch", err)
	}
	var reserved int64
	if err := targets["shard-a"].QueryRow(ctx, `SELECT reserved_bytes FROM app.storage_accounts WHERE owner_id=$1`, owner).
		Scan(&reserved); err != nil || reserved != 37 {
		t.Fatal("replaying the staged upload changed its quota", err)
	}

	renewal := wire.Access{Mutable: true, Fence: newPreparation.Fence}
	renewed, err := store.RenewUpload(ctx, status, renewal, "renew-before-cut")
	if err != nil || renewed.State != "STORED" {
		t.Fatal("retry of historical renewal lost its receipt", err)
	}
	if _, err := store.RenewUpload(ctx, status, renewal, "different-command"); fault.Code(err) != "operation_expired" {
		t.Fatal("uncorrelated renewal was treated as a replay", err)
	}

	var budgets bool
	err = targets["shard-b"].QueryRow(ctx, `SELECT q.committed_bytes=0 AND q.reserved_bytes=28
		AND w.reserved_bytes=99 AND NOT w.released AND r.remaining_bytes=28 AND w.recovery_epoch=$4
		AND EXISTS(SELECT FROM app.archive_admission_receipts a WHERE a.id=w.id AND a.owner_id=w.owner_id
			AND a.recovery_epoch=$4 AND a.requested_bytes=99)
		AND EXISTS(SELECT FROM app.upload_sessions u WHERE u.id=$3 AND u.reservation_bytes=0 AND u.archive_workflow_id=w.id)
		AND EXISTS(SELECT FROM app.upload_parts p WHERE p.upload_id=$3 AND p.part_number=1)
		AND (SELECT version=4 AND default_limit_bytes=2147483648 FROM app.storage_policy)
		AND NOT has_database_privilege('mp_media_runtime',current_database(),'CONNECT')
		FROM app.storage_accounts q JOIN app.archive_workflows w ON w.owner_id=q.owner_id
		JOIN app.import_item_budgets r ON r.workflow_id=w.id WHERE q.owner_id=$1 AND w.id=$2`,
		importer, entry.archive, entry.archiveUpload, fixture.Epoch).Scan(&budgets)
	if err != nil || !budgets {
		t.Fatal("import/temporary storage accounting or the closed runtime gate changed", err)
	}
	var globalCharge bool
	err = targets[catalog.ControlShard()].QueryRow(ctx, `SELECT c.reserved_bytes=99 AND r.charged_bytes=99
		AND r.owner_id=$2 AND r.recovery_epoch=$3 AND r.state='HELD' AND NOT p.ready
		FROM app.archive_global_capacity c CROSS JOIN runtime.control_placement p
		JOIN app.archive_global_reservations r ON r.id=$1 WHERE c.singleton AND p.singleton`,
		entry.archive, importer, fixture.Epoch).Scan(&globalCharge)
	if err != nil || !globalCharge {
		t.Fatal("global charge does not match the owner admission or control is active", err)
	}
	mediaStageExec(t, ctx, targets["shard-a"], `UPDATE app.storage_accounts SET usage_revision=usage_revision+1 WHERE owner_id=$1`, owner)
	if _, err := storagestage.Copy(ctx, sourceDSN, set.SetID, catalog, directory); err == nil ||
		!strings.Contains(err.Error(), "changed historical usage revisions") {
		t.Fatal("retry accepted a changed usage revision", err)
	}
	mediaStageExec(t, ctx, targets["shard-a"], `UPDATE app.storage_accounts SET usage_revision=$2 WHERE owner_id=$1`, owner, expectedRevision)
	mediaStageExec(t, ctx, targets["shard-a"], `UPDATE app.blob_objects SET sha256=repeat('f',64) WHERE object_key='fixture/original'`)
	if _, err := storagestage.Copy(ctx, sourceDSN, set.SetID, catalog, directory); err == nil ||
		!strings.Contains(err.Error(), "changed historical blob_objects") {
		t.Fatal("retry accepted a changed object", err)
	}
	if legacyMultipart != "" {
		t.Run("adopts_original_multipart", func(t *testing.T) {
			objects := inventoryObjectStore(t)
			job, err := store.Claim(ctx, []string{"UPLOAD_INIT"}, "migration-fixture")
			if err != nil || job == nil || job.AggregateID != entry.pendingUpload || job.Attempt != 2 {
				t.Fatal("staged transfer job was not resumed", job, err)
			}
			proof := storageStagePreparation(entry.pendingUpload, entry.pendingAsset, entry.memory, owner, fixture.Epoch, 37, "pending.jpg")
			authority := stageUploadAuthority{proof: proof, status: status}
			worker := upload.Worker{Repository: &store, Blobs: objects, Identity: authority, Memories: authority}
			if err := worker.Handlers()["UPLOAD_INIT"](ctx, *job); err != nil {
				t.Fatal(err)
			}
			if err := store.Finish(ctx, *job, "SUCCEEDED"); err != nil {
				t.Fatal(err)
			}
			result, err := store.Upload(ctx, owner, entry.pendingUpload)
			if err != nil || result.StorageID != legacyMultipart || result.State != "UPLOADING" {
				t.Fatal("existing multipart was not reused", err)
			}
			if err := targets["shard-a"].QueryRow(ctx, `SELECT reserved_bytes FROM app.storage_accounts WHERE owner_id=$1`, owner).
				Scan(&reserved); err != nil || reserved != 37 {
				t.Fatal("transfer replay changed the reserved byte count", err)
			}
		})
	}
}

type stageUploadAuthority struct {
	proof  wire.Preparation
	status identity.AccountStatus
}

func (a stageUploadAuthority) Status(_ context.Context, id string) (identity.AccountStatus, error) {
	if id != a.status.ID {
		return identity.AccountStatus{}, fault.New("resource_not_found")
	}
	return a.status, nil
}

func (a stageUploadAuthority) Preparation(_ context.Context, id, owner string) (wire.Preparation, error) {
	if id != a.proof.Fence.UploadID || owner != a.proof.Fence.OwnerID {
		return wire.Preparation{}, fault.New("resource_not_found")
	}
	return a.proof, nil
}

func storageStageHash(data string) string {
	digest := sha256.Sum256([]byte(data))
	return hex.EncodeToString(digest[:])
}

func verifyStagedContent(t *testing.T, ctx context.Context, db *pgx.Conn, entry stagedStorageFixture, owner, epoch string) {
	t.Helper()
	store := &postgres.Store{Pool: db, Epoch: epoch}
	original := attachments.Permission{Owner: true, Filename: "original.jpg", Fence: attachments.Fence{
		AssetID: entry.asset, UploadID: entry.upload, MemoryID: entry.memory, OwnerID: owner,
		OwnerGeneration: 1, MemoryGeneration: 1, AssetGeneration: 1, RecoveryEpoch: epoch,
	}}
	content, err := store.Content(ctx, original)
	if err != nil || content.Key != "fixture/original" || content.Bytes != 70 || content.SHA256 != storageStageHash(strings.Repeat("a", 70)) {
		t.Fatal("staged original is not readable in the new epoch", err)
	}
	old := original
	old.Fence.RecoveryEpoch = entry.epoch
	if _, err := store.Content(ctx, old); fault.Code(err) != "resource_not_found" {
		t.Fatal("new primary accepted access from the previous epoch", err)
	}
	variant := original
	variant.Owner = false
	variant.ManifestID = entry.manifest
	variant.Variant = &attachments.Variant{ID: entry.variant, BlobID: entry.variantBlob, Role: "DOWNLOAD", Bytes: 30,
		SHA256: storageStageHash(strings.Repeat("b", 30)), MIME: "image/jpeg", MetadataSanitized: true}
	shared, err := store.Content(ctx, variant)
	if err != nil || shared.Key != "fixture/variant" || shared.Bytes != 30 || shared.SHA256 != variant.Variant.SHA256 {
		t.Fatal("staged rendition is not readable with a valid permission", err)
	}
	t.Run("reads_staged_bytes_from_garage", func(t *testing.T) {
		objects := inventoryObjectStore(t)
		for _, fixture := range []struct{ key, content, hash string }{
			{content.Key, strings.Repeat("a", 70), content.SHA256},
			{shared.Key, strings.Repeat("b", 30), shared.SHA256},
		} {
			body, _, err := objects.Read(ctx, fixture.key, "")
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(io.LimitReader(body, 1024))
			_ = body.Close()
			if err != nil || len(data) != len(fixture.content) || storageStageHash(string(data)) != fixture.hash {
				t.Fatal("object bytes differ from the staged catalogue", err)
			}
		}
	})
}

func storageStagePreparation(id, asset, memory, owner, epoch string, bytes int64, filename string) wire.Preparation {
	return wire.Preparation{Kind: "IMAGE", Input: wire.Input{Filename: filename, Bytes: bytes, MIME: "image/jpeg"},
		RequestHash: make([]byte, 32), Fence: attachments.Fence{
			UploadID: id, AssetID: asset, MemoryID: memory, OwnerID: owner,
			AssetGeneration: 1, MemoryGeneration: 1, OwnerGeneration: 1, RecoveryEpoch: epoch}}
}

type stagedStorageFixture struct {
	memory, variant, variantBlob, epoch, archive, archiveUpload string
	asset, upload, manifest                                     string
	pendingAsset, pendingUpload                                 string
}

func seedStorageStage(t *testing.T, ctx context.Context, conn *pgx.Conn, owner, importer string) stagedStorageFixture {
	t.Helper()
	out := stagedStorageFixture{
		memory: uuid.NewString(), variant: uuid.NewString(), variantBlob: uuid.NewString(), epoch: uuid.NewString(),
		archive: uuid.NewString(), archiveUpload: uuid.NewString(),
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	mediaStageExec(t, ctx, tx, `UPDATE app.storage_policy SET version=4,default_limit_bytes=2147483648 WHERE singleton`)
	mediaStageExec(t, ctx, tx, `UPDATE app.runtime_control SET recovery_epoch=$1 WHERE singleton`, out.epoch)
	mediaStageExec(t, ctx, tx, `INSERT INTO app.storage_accounts(owner_id,generation,identity_version,limit_bytes,override_bytes,
		committed_bytes,reserved_bytes,version,usage_revision)
		VALUES($1,1,1,500,500,100,37,5,7),($2,1,1,2147483648,NULL,0,28,2,4)`, owner, importer)
	original, asset, uploadID := uuid.NewString(), uuid.NewString(), uuid.NewString()
	manifest := uuid.NewString()
	out.asset, out.upload, out.manifest = asset, uploadID, manifest
	mediaStageExec(t, ctx, tx, `INSERT INTO app.blob_objects(id,owner_id,purpose,object_key,state,expected_bytes,actual_bytes,sha256,accounted_bytes,recovery_epoch,asset_id)
		VALUES($1,$2,'ORIGINAL','fixture/original','AVAILABLE',70,70,$6,70,$3,$4),
			  ($5,$2,'VARIANT','fixture/variant','AVAILABLE',30,30,$7,30,$3,$4)`,
		original, owner, out.epoch, asset, out.variantBlob, storageStageHash(strings.Repeat("a", 70)), storageStageHash(strings.Repeat("b", 30)))
	mediaStageExec(t, ctx, tx, `INSERT INTO app.physical_assets(id,owner_id,memory_id,upload_id,owner_generation,memory_generation,generation,
		recovery_epoch,kind,filename,original_blob_id,state,manifest_id,original_available)
		VALUES($1,$2,$3,$4,1,1,1,$5,'IMAGE','fixture.jpg',$6,'READY',$7,true)`, asset, owner, out.memory, uploadID, out.epoch, original, manifest)
	mediaStageExec(t, ctx, tx, `INSERT INTO app.physical_variants(id,asset_id,generation,manifest_id,blob_id,role,mime,bytes,sha256,metadata_sanitized)
		VALUES($1,$2,1,$3,$4,'DOWNLOAD','image/jpeg',30,$5,true)`, out.variant, asset, manifest, out.variantBlob, storageStageHash(strings.Repeat("b", 30)))
	mediaStageExec(t, ctx, tx, `UPDATE app.physical_assets SET economy_variant_id=$1 WHERE id=$2`, out.variant, asset)
	mediaStageExec(t, ctx, tx, `INSERT INTO app.binding_receipts(asset_id,memory_id,owner_id,generation,logical_revision,last_event_id,recovery_epoch)
		VALUES($1,$2,$3,1,3,gen_random_uuid(),$4)`, asset, out.memory, owner, out.epoch)
	prepared := storageStagePreparation(uploadID, asset, out.memory, owner, out.epoch, 70, "fixture.jpg")
	hash := upload.Digest(prepared)
	mediaStageExec(t, ctx, tx, `INSERT INTO app.upload_sessions(id,owner_id,asset_id,blob_id,preparation,preparation_hash,expected_bytes,
		reservation_bytes,reservation_settled,part_count,state)
		VALUES($1,$2,$3,$4,$5,$6,70,70,true,1,'STORED')`, uploadID, owner, asset, original, prepared, hash[:])

	mediaStageExec(t, ctx, tx, `INSERT INTO app.upload_commands(owner_id,upload_id,action,key_hash,request_hash)
		VALUES($1,$2,'renew',sha256('renew-before-cut'),sha256('"renew"'))`, owner, uploadID)

	pendingBlob, pendingAsset, pendingUpload := uuid.NewString(), uuid.NewString(), uuid.NewString()
	out.pendingAsset, out.pendingUpload = pendingAsset, pendingUpload
	mediaStageExec(t, ctx, tx, `INSERT INTO app.blob_objects(id,owner_id,purpose,object_key,expected_bytes,recovery_epoch,asset_id)
		VALUES($1,$2,'ORIGINAL','fixture/pending',37,$3,$4)`, pendingBlob, owner, out.epoch, pendingAsset)
	mediaStageExec(t, ctx, tx, `INSERT INTO app.physical_assets(id,owner_id,memory_id,upload_id,owner_generation,memory_generation,generation,
		recovery_epoch,kind,filename,original_blob_id)
		VALUES($1,$2,$3,$4,1,1,1,$5,'IMAGE','pending.jpg',$6)`, pendingAsset, owner, out.memory, pendingUpload, out.epoch, pendingBlob)
	pendingPrepared := storageStagePreparation(pendingUpload, pendingAsset, out.memory, owner, out.epoch, 37, "pending.jpg")
	pendingHash := upload.Digest(pendingPrepared)
	mediaStageExec(t, ctx, tx, `INSERT INTO app.upload_sessions(id,owner_id,asset_id,blob_id,preparation,preparation_hash,expected_bytes,
		reservation_bytes,part_count) VALUES($1,$2,$3,$4,$5,$6,37,37,1)`, pendingUpload, owner, pendingAsset, pendingBlob, pendingPrepared, pendingHash[:])

	oldJob, oldLease := uuid.NewString(), uuid.NewString()
	mediaStageExec(t, ctx, tx, `INSERT INTO app.jobs(id,owner_id,kind,aggregate_type,aggregate_id,dedupe_key,state,attempt_count,
		lease_token,lease_until,available_at) VALUES($1,$2,'UPLOAD_INIT','upload',$3,$4,'RUNNING',1,$5,
		now()+interval '1 minute',now()-interval '1 minute')`, oldJob, owner, pendingUpload, "upload-init:"+pendingUpload, oldLease)
	mediaStageExec(t, ctx, tx, `INSERT INTO app.job_attempts(job_id,attempt_no,lease_token,worker_role)
		VALUES($1,1,$2,'previous-worker')`, oldJob, oldLease)
	mediaStageExec(t, ctx, tx, `INSERT INTO app.storage_writes(id,owner_id,blob_id,job_id,lease_token,recovery_epoch,not_before)
		VALUES(gen_random_uuid(),$1,$2,$3,$4,$5,now()-interval '30 seconds')`, owner, pendingBlob, oldJob, oldLease, out.epoch)
	archiveBlob, item := uuid.NewString(), uuid.NewString()
	mediaStageExec(t, ctx, tx, `INSERT INTO app.archive_workflows(id,owner_id,kind,generation,owner_generation,recovery_epoch,state,requested_bytes,reserved_bytes)
		VALUES($1,$2,'IMPORT',1,1,$3,'ACTIVE',99,99)`, out.archive, importer, out.epoch)
	mediaStageExec(t, ctx, tx, `INSERT INTO app.blob_objects(id,owner_id,purpose,object_key,expected_bytes,recovery_epoch,archive_workflow_id)
		VALUES($1,$2,'IMPORT','fixture/import',40,$3,$4)`, archiveBlob, importer, out.epoch, out.archive)
	mediaStageExec(t, ctx, tx, `INSERT INTO app.upload_sessions(id,owner_id,blob_id,preparation,preparation_hash,expected_bytes,
		reservation_bytes,part_count,archive_workflow_id)
		VALUES($1,$2,$3,'{}',sha256('archive'),40,0,1,$4)`, out.archiveUpload, importer, archiveBlob, out.archive)
	mediaStageExec(t, ctx, tx, `INSERT INTO app.upload_parts(upload_id,part_number,expected_bytes,expected_sha256)
		VALUES($1,1,40,repeat('c',64))`, out.archiveUpload)
	mediaStageExec(t, ctx, tx, `INSERT INTO app.import_item_budgets(workflow_id,item_key,owner_id,request_hash,reserved_bytes,remaining_bytes)
		VALUES($1,$2,$3,sha256('item'),28,28)`, out.archive, item, importer)
	mediaStageExec(t, ctx, tx, `INSERT INTO app.import_budget_files(workflow_id,item_key,file_key,input,reservation_bytes)
		VALUES($1,$2,gen_random_uuid(),'{}',28)`, out.archive, item)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return out
}

func newStorageStageDatabase(t *testing.T, ctx context.Context, node testkit.SQLShardNode) (string, *pgx.Conn) {
	t.Helper()
	admin, err := pgx.Connect(ctx, node.AdminDSN)
	if err != nil {
		t.Fatal("isolated PostgreSQL admin unavailable")
	}
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	name := "media_stage_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	quoted := pgx.Identifier{name}.Sanitize()
	mediaStageExec(t, ctx, admin, "CREATE DATABASE "+quoted+" OWNER mp_media_owner")
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP DATABASE "+quoted); err != nil {
			t.Error("could not clean up storage staging fixture")
		}
	})
	mediaStageExec(t, ctx, admin, "REVOKE CONNECT ON DATABASE "+quoted+" FROM PUBLIC")
	mediaStageExec(t, ctx, admin, "GRANT CONNECT ON DATABASE "+quoted+" TO mp_media_migration")
	address, err := url.Parse(node.MigrationDSN)
	if err != nil {
		t.Fatal("invalid fixture migration endpoint")
	}
	address.Path = "/" + name
	dsn := address.String()
	db, err := shards.OpenMigration(ctx, dsn, "media")
	if err != nil {
		t.Fatal("isolated Media migration connection unavailable")
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	mediaStageExec(t, ctx, db, `SET ROLE mp_media_owner;
		CREATE SCHEMA app;
		CREATE SCHEMA runtime;
		GRANT USAGE ON SCHEMA app,runtime TO mp_media_runtime`)
	if err := migrations.Apply(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	return dsn, db
}

type mediaStageExecutor interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func mediaStageExec(t *testing.T, ctx context.Context, db mediaStageExecutor, stmt string, args ...any) {
	t.Helper()
	if _, err := db.Exec(ctx, stmt, args...); err != nil {
		t.Fatal(err)
	}
}
