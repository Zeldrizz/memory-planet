//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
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
	privacy "memoryplanet/contracts/privacy"
	uploadwire "memoryplanet/contracts/uploads"
	"memoryplanet/memories/internal/librarystage"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/memories/migrations"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func TestStageLegacyLibraryPreservesAuthorshipAndAccess(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_memories")
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	catalog, err := shards.NewCatalog(shards.Spec{
		Format: 1, MapVersion: 1, Service: "memories", RecoveryEpoch: fixture.Epoch,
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
		dsn, db := newLibraryStageDatabase(t, ctx, fixture.Nodes[i])
		if err := shards.Initialize(ctx, dsn, catalog, endpoint.ID); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(directory, endpoint.DSNFile), []byte(dsn), 0600); err != nil {
			t.Fatal(err)
		}
		targets[endpoint.ID] = db
	}
	sourceDSN, source := newLibraryStageDatabase(t, ctx, fixture.Nodes[0])
	owners := make(map[string]string)
	for i := 1; i <= 32 && len(owners) < 2; i++ {
		id := fmt.Sprintf("10000000-0000-0000-0000-%012d", i)
		route, err := catalog.Owner(id)
		if err != nil {
			t.Fatal(err)
		}
		owners[route.ShardID] = id
	}
	owner, author := owners["shard-a"], owners["shard-b"]
	if owner == "" || author == "" {
		t.Fatal("fixture requires separate storage owner and author primaries")
	}
	entry := seedLegacyLibrary(t, ctx, source, owner, author)
	pendingUpload := seedPendingLibraryUpload(t, ctx, source, entry.memory, owner, author)
	pending, envelopeHash := seedStagePrivacy(t, ctx, source, owner, entry.memory)
	stageExec(t, ctx, source, `INSERT INTO app.idempotency_records
		(actor_id,route_scope,key_hash,request_hash,resource_id,result_status,safe_result,state,expires_at)
		VALUES
		($1,'POST /api/v1/memories',sha256('legacy-create'::bytea),sha256('create-frame'::bytea),$2,201,
			jsonb_build_object('id',$2::uuid),'SUCCEEDED',now()+interval '1 hour'),
		($1,'DELETE /api/v1/memories/'||$2::uuid::text,sha256('legacy-privacy'::bytea),sha256('privacy-frame'::bytea),$2,202,
			jsonb_build_object('id',$2::uuid,'operation_id',$3::uuid),'PENDING',now()-interval '1 day'),
		($1,'POST /api/v1/memories',sha256('expired-create'::bytea),sha256('create-frame'::bytea),$2,201,
			jsonb_build_object('id',$2::uuid),'SUCCEEDED',now()-interval '1 day')`, author, entry.memory, pending)
	stageExec(t, ctx, source, `INSERT INTO app.projection_changes(owner_id,revision,memory_id,requires_snapshot)
		VALUES($1,1,$2,true)`, owner, entry.memory)
	stageExec(t, ctx, source, `UPDATE app.privacy_intents SET envelope_hash=repeat('0',64) WHERE id=$1`, pending)
	set := recovery.Fence{SetID: uuid.NewString(), Epoch: 1}
	if _, err := recovery.Change(ctx, source, set, true); err != nil {
		t.Fatal(err)
	}
	if _, err := librarystage.Copy(ctx, sourceDSN, set.SetID, catalog, directory); err == nil ||
		!strings.Contains(err.Error(), "runtime sessions and CONNECT closed") {
		t.Fatal("staging accepted a target with runtime access", err)
	}
	for _, target := range targets {
		var name string
		var provenanceAccess bool
		if err := target.QueryRow(ctx, `SELECT current_database(), has_table_privilege('mp_memories_runtime',
			'runtime.legacy_stage_source', 'SELECT,INSERT,UPDATE,DELETE')`).Scan(&name, &provenanceAccess); err != nil {
			t.Fatal(err)
		}
		if provenanceAccess {
			t.Fatal("runtime can access migration provenance")
		}
		stageExec(t, ctx, target, "REVOKE CONNECT ON DATABASE "+pgx.Identifier{name}.Sanitize()+" FROM mp_memories_runtime")
	}
	if _, err := librarystage.Copy(ctx, sourceDSN, set.SetID, catalog, directory); err == nil ||
		!strings.Contains(err.Error(), "no matching encrypted envelope") {
		t.Fatal("staging accepted inconsistent encrypted bytes", err)
	}
	if _, err := recovery.Change(ctx, source, set, false); err != nil {
		t.Fatal(err)
	}
	stageExec(t, ctx, source, `UPDATE app.privacy_intents SET envelope_hash=$2 WHERE id=$1`, pending, envelopeHash)
	set = recovery.Fence{SetID: uuid.NewString(), Epoch: 2}
	if _, err := recovery.Change(ctx, source, set, true); err != nil {
		t.Fatal(err)
	}
	if _, err := librarystage.Verify(ctx, sourceDSN, set.SetID, catalog, directory); err == nil ||
		!strings.Contains(err.Error(), "no recorded staging source") {
		t.Fatal("verification accepted an unstaged target", err)
	}
	var staged map[string]uint64
	for range 2 {
		counts, err := librarystage.Copy(ctx, sourceDSN, set.SetID, catalog, directory)
		if err != nil {
			t.Fatal(err)
		}
		if counts["memories"] != 1 || counts["subjects"] != 4 || counts["friendships"] != 2 ||
			counts["collection_members"] != 1 || counts["attachment_slots"] != 2 || counts["memory_tags"] != 1 ||
			counts["resource_owners"] != 4 || counts["privacy_intents"] != 1 || counts["jobs"] != 2 ||
			counts["job_attempts"] != 2 || counts["projection_changes"] != 1 || counts["legacy_command_receipts"] != 4 || counts["upload_sagas"] != 2 {
			t.Fatal("incomplete or duplicated library staging", counts)
		}
		staged = counts
	}
	verified, err := librarystage.Verify(ctx, sourceDSN, set.SetID, catalog, directory)
	if err != nil || !maps.Equal(staged, verified) {
		t.Fatal("read-only verification did not match staging counts", verified, err)
	}
	var sourceDatabase string
	if err := source.QueryRow(ctx, `SELECT database_id::text FROM runtime.recovery_barrier WHERE singleton`).Scan(&sourceDatabase); err != nil {
		t.Fatal(err)
	}
	for id, target := range targets {
		var match bool
		err := target.QueryRow(ctx, `SELECT source_database_id=$1 AND source_set_id=$2 AND source_barrier_epoch=$3
			FROM runtime.legacy_stage_source WHERE singleton`, sourceDatabase, set.SetID, set.Epoch).Scan(&match)
		if err != nil || !match {
			t.Fatal("missing frozen source binding", id, err)
		}
	}
	verifyStagedPrivacy(t, ctx, targets["shard-a"], pending, envelopeHash, owner)
	var pendingOK bool
	err = targets["shard-a"].QueryRow(ctx, `SELECT u.state='PENDING' AND u.actor_id=$2
		AND u.preparation#>>'{fence,recovery_epoch}'=$3 AND j.state='RETRY_WAIT'
		AND j.owner_id=$4 AND j.lease_token IS NULL
		AND j.attempt_count=1 AND a.finished_at IS NOT NULL AND a.outcome='RETRY_WAIT'
		FROM app.upload_sagas u JOIN app.jobs j ON j.aggregate_id=u.id AND j.kind='UPLOAD_SAGA'
		JOIN app.job_attempts a ON a.job_id=j.id WHERE u.id=$1`,
		pendingUpload, author, catalog.Epoch(), owner).Scan(&pendingOK)
	if err != nil || !pendingOK {
		t.Fatal("pending Memories upload lost its job or participant", err)
	}
	var pendingReplay bool
	err = targets["shard-b"].QueryRow(ctx, `SELECT replayable AND target_id=$2
		FROM app.legacy_command_receipts WHERE actor_id=$1 AND resource_id=$3`,
		author, owner, pendingUpload).Scan(&pendingReplay)
	if err != nil || !pendingReplay {
		t.Fatal("retry would not resume the pending admission", err)
	}

	var matched int
	err = targets["shard-b"].QueryRow(ctx, `SELECT count(*) FROM app.legacy_command_receipts
		WHERE actor_id=$1 AND target_id=$2 AND resource_id=$3 AND replayable AND (
			(result_status=201 AND operation_id IS NULL AND key_hash=sha256('legacy-create'::bytea))
			OR (result_status=202 AND operation_id=$4 AND privacy_owner_id=$2 AND key_hash=sha256('legacy-privacy'::bytea))
		)`, author, owner, entry.memory, pending).Scan(&matched)
	if err != nil || matched != 2 {
		t.Fatal("legacy receipt lost its author shard, owner or operation", matched, err)
	}
	var encoded []byte
	err = targets["shard-a"].QueryRow(ctx, `SELECT preparation FROM app.upload_sagas
		WHERE id=$1 AND owner_id=$2 AND actor_id=$3 AND state='BOUND'`, entry.upload, owner, author).Scan(&encoded)
	var prepared uploadwire.Preparation
	if err != nil || json.Unmarshal(encoded, &prepared) != nil ||
		prepared.Fence.RecoveryEpoch != catalog.Epoch() || prepared.Fence.AssetID != entry.attachment ||
		prepared.Fence.MemoryID != entry.memory || prepared.Input.Bytes != 70 ||
		len(prepared.RequestHash) != 32 {
		t.Fatal("completed upload lost its preparation", err)
	}
	result := entry.result
	result.Fence.RecoveryEpoch = catalog.Epoch()
	store := postgres.Store{Pool: targets["shard-a"], Epoch: catalog.Epoch()}
	receipt, err := store.ApplyAttachment(ctx, result, identity.AccountStatus{ID: owner, State: "ACTIVE", Provisioned: true, Generation: 1, Version: 1})
	if err != nil || receipt.Revision != result.Revision || receipt.Terminal {
		t.Fatal("same-revision physical result could not be acknowledged after epoch change", err)
	}
	var uploadReplay bool
	err = targets["shard-b"].QueryRow(ctx, `SELECT target_id=$2 AND resource_id=$3 AND replayable
		FROM app.legacy_command_receipts WHERE actor_id=$1 AND resource_id=$3 AND route_scope=$4`,
		author, owner, entry.upload, "POST /api/v1/memories/"+entry.memory+"/uploads").Scan(&uploadReplay)
	if err != nil || !uploadReplay {
		t.Fatal("completed upload receipt cannot be served by its owner", err)
	}
	for kind, id := range map[string]string{"memory": entry.memory, "collection": entry.album, "asset": entry.attachment} {
		route, err := catalog.Owner(id)
		if err != nil {
			t.Fatal(err)
		}
		var storedOwner string
		err = targets[route.ShardID].QueryRow(ctx, `SELECT owner_id::text FROM app.resource_owners
			WHERE kind=$1 AND resource_id=$2`, kind, id).Scan(&storedOwner)
		if err != nil || storedOwner != owner {
			t.Fatal("historical resource location lost", kind, err)
		}
	}
	read, err := targets["shard-a"].BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback(ctx)
	// As on the regular read path, only subjects confirmed by Identity enter
	// the read scope. An absent scope deliberately denies even the editor.
	stageExec(t, ctx, read, `SELECT set_config('app.readable_owners',jsonb_build_array($1::uuid,$2::uuid)::text,true)`, owner, author)
	var owned bool
	err = read.QueryRow(ctx, `SELECT
		m.owner_id=$2 AND m.created_by=$3 AND m.body_markdown='' AND m.state='PUBLISHED'
		AND ST_X(m.approved_location)=69.24 AND ST_Y(m.approved_location)=41.31
		AND a.id=$4 AND a.owner_id=$2 AND a.state='READY'
		AND cm.collection_id=$5 AND cm.position=10
		AND EXISTS(SELECT FROM app.collection_members c WHERE c.collection_id=$5 AND c.user_id=$3 AND c.role='editor')
		AND app.can_view_memory($3,m) AND app.can_edit_memory($3,m) AND NOT app.can_view_memory($6,m)
		AND EXISTS(SELECT FROM app.audit_events history WHERE history.memory_id=m.id AND history.actor_id=$3)
		AND EXISTS(SELECT FROM app.friendships f WHERE f.user_low_id=least($2::uuid,$3::uuid)
			AND f.user_high_id=greatest($2::uuid,$3::uuid) AND f.state='ACCEPTED')
		FROM app.memories m JOIN app.attachment_slots a ON a.memory_id=m.id
		JOIN app.collection_memories cm ON cm.memory_id=m.id WHERE m.id=$1`,
		entry.memory, owner, author, entry.attachment, entry.album, uuid.NewString()).Scan(&owned)
	if err != nil || !owned {
		t.Fatal("staged content, author, access, or attachment changed", err)
	}
	if err := read.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var mirrored bool
	err = targets["shard-b"].QueryRow(ctx, `SELECT
		EXISTS(SELECT FROM app.friendships WHERE user_low_id=least($1::uuid,$2::uuid)
			AND user_high_id=greatest($1::uuid,$2::uuid) AND state='ACCEPTED')
		AND NOT EXISTS(SELECT FROM app.memories)`, owner, author).Scan(&mirrored)
	if err != nil || !mirrored {
		t.Fatal("relationship mirror missing or memory exists on the author's shard", err)
	}
	extraLink := uuid.NewString()
	stageExec(t, ctx, targets["shard-b"], `INSERT INTO app.resource_owners(kind,resource_id,owner_id) VALUES('memory',$1,$2)`, extraLink, owner)
	if _, err := librarystage.Verify(ctx, sourceDSN, set.SetID, catalog, directory); err == nil ||
		!strings.Contains(err.Error(), "unmatched resource_owners") {
		t.Fatal("verification accepted an extra resource owner", err)
	}
	stageExec(t, ctx, targets["shard-b"], `DELETE FROM app.resource_owners WHERE kind='memory' AND resource_id=$1`, extraLink)
	stageExec(t, ctx, targets["shard-a"], `UPDATE app.collection_members SET role='viewer' WHERE collection_id=$1 AND user_id=$2`, entry.album, author)
	if _, err := librarystage.Verify(ctx, sourceDSN, set.SetID, catalog, directory); err == nil ||
		!strings.Contains(err.Error(), "changed historical collection_members") {
		t.Fatal("verification accepted a changed album grant", err)
	}
	if _, err := librarystage.Copy(ctx, sourceDSN, set.SetID, catalog, directory); err == nil ||
		!strings.Contains(err.Error(), "changed historical collection_members") {
		t.Fatal("retry accepted a changed album grant", err)
	}

	if _, err := recovery.Change(ctx, source, set, false); err != nil {
		t.Fatal(err)
	}
	otherSet := recovery.Fence{SetID: uuid.NewString(), Epoch: 3}
	if _, err := recovery.Change(ctx, source, otherSet, true); err != nil {
		t.Fatal(err)
	}
	if _, err := librarystage.Copy(ctx, sourceDSN, otherSet.SetID, catalog, directory); err == nil ||
		!strings.Contains(err.Error(), "bound to a different frozen source") {
		t.Fatal("staging retried against a later freeze of the same rows", err)
	}
	if _, err := librarystage.Verify(ctx, sourceDSN, otherSet.SetID, catalog, directory); err == nil ||
		!strings.Contains(err.Error(), "bound to a different frozen source") {
		t.Fatal("verification accepted another freeze of identical data", err)
	}
	if _, err := recovery.Change(ctx, source, otherSet, false); err != nil {
		t.Fatal(err)
	}
	foreign := uuid.NewString()
	stageExec(t, ctx, source, `INSERT INTO app.collections(id,owner_id,title) VALUES($1,$2,'Foreign fixture')`, foreign, author)
	stageExec(t, ctx, source, `INSERT INTO app.collection_memories(owner_id,collection_id,memory_id,position)
		VALUES($1,$2,$3,20)`, owner, foreign, entry.memory)
	newSet := recovery.Fence{SetID: uuid.NewString(), Epoch: 4}
	if _, err := recovery.Change(ctx, source, newSet, true); err != nil {
		t.Fatal(err)
	}
	if _, err := librarystage.Copy(ctx, sourceDSN, newSet.SetID, catalog, directory); err == nil ||
		!strings.Contains(err.Error(), "cross-owner album links") {
		t.Fatal("staging accepted an unresolved album ownership conflict", err)
	}
}

func seedStagePrivacy(t *testing.T, ctx context.Context, db *pgx.Conn, owner, memory string) (string, string) {
	t.Helper()
	id, job, lease := uuid.NewString(), uuid.NewString(), uuid.NewString()
	target, err := json.Marshal(map[string]string{"memory_id": memory})
	if err != nil {
		t.Fatal(err)
	}
	envelope, err := privacysink.Encrypt(memoryReadKeys(), privacy.Intent{ID: id, Producer: "memories", OwnerID: owner,
		Generation: 1, Action: "MEMORY_PRIVATE", Targets: target, CreatedAt: time.Now().UTC()})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := envelope.Encode()
	if err != nil {
		t.Fatal(err)
	}
	hash := privacy.HexHash(raw)
	stageExec(t, ctx, db, `INSERT INTO app.privacy_intents(id,owner_id,action,targets,payload_digest,envelope,envelope_hash)
		VALUES($1,$2,'MEMORY_PRIVATE',$3,$4,$5,$6)`, id, owner, target, envelope.Digest, raw, hash)
	stageExec(t, ctx, db, `INSERT INTO app.jobs(id,owner_id,kind,aggregate_type,aggregate_id,dedupe_key,state,attempt_count,
		lease_token,lease_until,heartbeat_at) VALUES($1,$2,'PRIVACY_JOURNAL','privacy_intent',$3,$4,'RUNNING',1,
		$5,clock_timestamp()+interval '1 minute',clock_timestamp())`, job, owner, id, "privacy:"+id, lease)
	stageExec(t, ctx, db, `INSERT INTO app.job_attempts(job_id,attempt_no,lease_token,worker_role)
		VALUES($1,1,$2,'fixture')`, job, lease)
	return id, hash
}

func verifyStagedPrivacy(t *testing.T, ctx context.Context, db *pgx.Conn, id, hash, owner string) {
	t.Helper()
	var raw []byte
	var valid bool
	err := db.QueryRow(ctx, `SELECT p.envelope, p.owner_id=$2 AND p.state='PENDING' AND p.envelope_hash=$3
		AND j.owner_id=$2 AND j.state='RETRY_WAIT' AND j.attempt_count=1
		AND j.lease_token IS NULL AND j.lease_until IS NULL AND j.heartbeat_at IS NULL
		AND a.finished_at IS NOT NULL AND a.outcome='RETRY_WAIT' AND a.error_code='migration_interrupted'
		FROM app.privacy_intents p
		JOIN app.jobs j ON j.aggregate_id=p.id
		JOIN app.job_attempts a ON a.job_id=j.id WHERE p.id=$1`, id, owner, hash).Scan(&raw, &valid)
	if err != nil || !valid || privacy.HexHash(raw) != hash {
		t.Fatal("staging changed the journal envelope or retained a stale lease", err)
	}
	var envelope privacy.Envelope
	if err := json.Unmarshal(raw, &envelope); err != nil {
		t.Fatal(err)
	}
	intent, err := privacysink.Decrypt(memoryReadKeys(), envelope)
	if err != nil || intent.ID != id || intent.OwnerID != owner {
		t.Fatal("staged envelope cannot be replayed", err)
	}
}

func seedPendingLibraryUpload(t *testing.T, ctx context.Context, db *pgx.Conn, memory, owner, actor string) string {
	t.Helper()
	id, asset, job, lease := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	var epoch string
	if err := db.QueryRow(ctx, `SELECT recovery_epoch::text FROM app.runtime_control WHERE singleton`).Scan(&epoch); err != nil {
		t.Fatal(err)
	}
	input := uploadwire.Preparation{Kind: "IMAGE", Input: uploadwire.Input{Filename: "awaiting.jpg", MIME: "image/jpeg", Bytes: 31},
		RequestHash: make([]byte, 32), Fence: attachments.Fence{
			AssetID: asset, UploadID: id, MemoryID: memory, OwnerID: owner,
			AssetGeneration: 1, MemoryGeneration: 1, OwnerGeneration: 1, RecoveryEpoch: epoch}}
	stageExec(t, ctx, db, `INSERT INTO app.attachment_slots(id,owner_id,memory_id,state,kind,display_name,position,
		memory_generation,owner_generation,upload_session_id) VALUES($1,$2,$3,'RESERVED','IMAGE','Pending',2,1,1,$4)`, asset, owner, memory, id)
	stageExec(t, ctx, db, `INSERT INTO app.upload_sagas(id,owner_id,asset_id,preparation,actor_id)
		VALUES($1,$2,$3,$4,$5)`, id, owner, asset, input, actor)
	stageExec(t, ctx, db, `INSERT INTO app.jobs(id,owner_id,kind,aggregate_type,aggregate_id,dedupe_key,state,attempt_count,
		lease_token,lease_until) VALUES($1,$2,'UPLOAD_SAGA','upload_saga',$3,$4,'RUNNING',1,$5,now()+interval '1 minute')`, job, owner, id, "upload-saga:"+id, lease)
	stageExec(t, ctx, db, `INSERT INTO app.job_attempts(job_id,attempt_no,lease_token,worker_role)
		VALUES($1,1,$2,'legacy-upload')`, job, lease)
	stageExec(t, ctx, db, `INSERT INTO app.idempotency_records(actor_id,route_scope,key_hash,request_hash,resource_id,
		result_status,safe_result,state) VALUES($1,$2,sha256('paused-upload'::bytea),$3,$4,201,jsonb_build_object('id',$4::uuid),'PENDING')`,
		actor, "POST /api/v1/memories/"+memory+"/uploads", input.RequestHash, id)
	return id
}

type legacyLibraryFixture struct {
	memory, album, attachment, upload string
	result                            attachments.Result
}

func seedLegacyLibrary(t *testing.T, ctx context.Context, db *pgx.Conn, owner, author string) legacyLibraryFixture {
	t.Helper()
	entry := legacyLibraryFixture{memory: uuid.NewString(), album: uuid.NewString(), attachment: uuid.NewString(), upload: uuid.NewString()}
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	category, tag := uuid.NewString(), uuid.NewString()
	stageExec(t, ctx, tx, `INSERT INTO app.subjects(id,display_name,state,generation,version,provisioned)
		VALUES($1,'Storage owner','ACTIVE',1,1,true),($2,'Original author','ACTIVE',1,1,true)`, owner, author)
	stageExec(t, ctx, tx, `INSERT INTO app.friendships(user_low_id,user_high_id,requested_by,state,accepted_at)
		VALUES(least($1::uuid,$2::uuid),greatest($1::uuid,$2::uuid),$2,'ACCEPTED',now())`, owner, author)
	stageExec(t, ctx, tx, `INSERT INTO app.access_categories(id,owner_id,name,normalized_name,is_private_system)
		VALUES($1,$2,'Private','private',true)`, category, owner)
	stageExec(t, ctx, tx, `INSERT INTO app.memories(id,owner_id,created_by,access_category_id,state,approved_location,location_source)
		VALUES($1,$2,$3,$4,'PUBLISHED',ST_SetSRID(ST_Point(69.24,41.31),4326),'MANUAL')`, entry.memory, owner, author, category)
	epoch := uuid.NewString()
	stageExec(t, ctx, tx, `UPDATE app.runtime_control SET recovery_epoch=$1 WHERE singleton`, epoch)
	stageExec(t, ctx, tx, `INSERT INTO app.attachment_slots(id,owner_id,memory_id,state,kind,display_name,
		position,memory_generation,owner_generation,physical_revision,upload_session_id)
		VALUES($1,$2,$3,'READY','IMAGE','Fixture',1,1,1,1,$4)`, entry.attachment, owner, entry.memory, entry.upload)
	proof := uploadwire.Preparation{Kind: "IMAGE", Input: uploadwire.Input{Filename: "fixture.jpg", MIME: "image/jpeg", Bytes: 70},
		RequestHash: make([]byte, 32), Fence: attachments.Fence{
			AssetID: entry.attachment, UploadID: entry.upload, OwnerID: owner, MemoryID: entry.memory,
			OwnerGeneration: 1, MemoryGeneration: 1, AssetGeneration: 1, RecoveryEpoch: epoch}}
	entry.result = attachments.Result{Fence: proof.Fence, Revision: 1, State: "READY", Descriptor: attachments.Descriptor{
		ManifestID: uuid.NewString(), SourceQuality: "ORIGINAL", OriginalAvailable: true, Retryable: true,
		Variants: []attachments.Variant{{ID: uuid.NewString(), BlobID: uuid.NewString(), SHA256: strings.Repeat("a", 64),
			Role: "DISPLAY", Bytes: 70, MIME: "image/png", MetadataSanitized: true}},
	}}
	resultBytes, err := json.Marshal(entry.result)
	if err != nil {
		t.Fatal(err)
	}
	receiptHash := sha256.Sum256(resultBytes)
	stageExec(t, ctx, tx, `UPDATE app.attachment_slots SET descriptor=$2,physical_hash=$3 WHERE id=$1`,
		entry.attachment, entry.result.Descriptor, receiptHash[:])
	stageExec(t, ctx, tx, `INSERT INTO app.upload_sagas(id,owner_id,asset_id,preparation,state,completed_at,actor_id)
		VALUES($1,$2,$3,$4,'BOUND',now(),$5)`, entry.upload, owner, entry.attachment, proof, author)
	stageExec(t, ctx, tx, `INSERT INTO app.idempotency_records
		(actor_id,route_scope,key_hash,request_hash,resource_id,result_status,safe_result)
		VALUES($1,$2,sha256('old-upload'::bytea),$3,$4,201,jsonb_build_object('id',$4::uuid))`,
		author, "POST /api/v1/memories/"+entry.memory+"/uploads", proof.RequestHash, entry.upload)

	stageExec(t, ctx, tx, `INSERT INTO app.collections(id,owner_id,title,collaborative) VALUES($1,$2,'Shared fixture',true)`, entry.album, owner)
	stageExec(t, ctx, tx, `INSERT INTO app.collection_members(collection_id,user_id,role) VALUES($1,$2,'editor')`, entry.album, author)
	stageExec(t, ctx, tx, `INSERT INTO app.collection_memories(owner_id,collection_id,memory_id,position)
		VALUES($1,$2,$3,10)`, owner, entry.album, entry.memory)
	stageExec(t, ctx, tx, `INSERT INTO app.tags(id,owner_id,name,normalized_name) VALUES($1,$2,'Fixture','fixture')`, tag, owner)
	stageExec(t, ctx, tx, `INSERT INTO app.memory_tags(owner_id,memory_id,tag_id) VALUES($1,$2,$3)`, owner, entry.memory, tag)
	stageExec(t, ctx, tx, `INSERT INTO app.audit_events(owner_id,actor_id,action,entity_type,entity_id,memory_id)
		VALUES($1,$2,'memory.created','memory',$3,$3)`, owner, author, entry.memory)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return entry
}

func newLibraryStageDatabase(t *testing.T, ctx context.Context, node testkit.SQLShardNode) (string, *pgx.Conn) {
	t.Helper()
	admin, err := pgx.Connect(ctx, node.AdminDSN)
	if err != nil {
		t.Fatal("isolated PostgreSQL admin unavailable")
	}
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	name := "library_stage_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	quoted := pgx.Identifier{name}.Sanitize()
	stageExec(t, ctx, admin, "CREATE DATABASE "+quoted+" OWNER mp_memories_owner")
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP DATABASE "+quoted); err != nil {
			t.Error("could not clean up library staging fixture")
		}
	})
	stageExec(t, ctx, admin, "REVOKE CONNECT ON DATABASE "+quoted+" FROM PUBLIC")
	stageExec(t, ctx, admin, "GRANT CONNECT ON DATABASE "+quoted+" TO mp_memories_migration,mp_memories_runtime")
	address, err := url.Parse(node.AdminDSN)
	if err != nil {
		t.Fatal("invalid fixture endpoint")
	}
	address.Path = "/" + name
	setup, err := pgx.Connect(ctx, address.String())
	if err != nil {
		t.Fatal("isolated library database unavailable")
	}
	defer setup.Close(ctx)
	stageExec(t, ctx, setup, `CREATE EXTENSION postgis;
		CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
		CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
		GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime`)

	address, err = url.Parse(node.MigrationDSN)
	if err != nil {
		t.Fatal("invalid fixture migration endpoint")
	}
	address.Path = "/" + name
	dsn := address.String()
	if err := migrations.Apply(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	db, err := shards.OpenMigration(ctx, dsn, "memories")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	stageExec(t, ctx, db, "SET ROLE mp_memories_owner")
	return dsn, db
}

type libraryStageExecutor interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func stageExec(t *testing.T, ctx context.Context, db libraryStageExecutor, stmt string, args ...any) {
	t.Helper()
	if _, err := db.Exec(ctx, stmt, args...); err != nil {
		t.Fatal(err)
	}
}
