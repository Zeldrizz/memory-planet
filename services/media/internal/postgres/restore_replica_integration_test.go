//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/replication"
	"memoryplanet/media/internal/s3store"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/recoveryset"
	"memoryplanet/platform/testkit"
)

func checkPinnedReplicaRestore(t *testing.T, fixture testkit.SQLShardFixture, cfg s3store.Config, s3Client *s3.Client, manifest recoveryset.Manifest, parts [][]byte, small string) {
	t.Helper()
	ctx := t.Context()
	evidence := t.TempDir()
	if err := os.Chmod(evidence, 0700); err != nil {
		t.Fatal(err)
	}
	set := signedReplicaFixture(t, evidence, manifest, parts)
	binding := set.MediaBinding()
	next := wire.ReplicationTarget{ID: uuid.NewString(), Epoch: binding.TargetEpoch,
		SourceBucket: cfg.S3Bucket, Bucket: cfg.S3Bucket + "-next"}
	if _, err := s3Client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &next.Bucket}); err != nil {
		t.Fatal(err)
	}
	if _, err := s3Client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{Bucket: &next.Bucket,
		VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled}}); err != nil {
		t.Fatal(err)
	}
	for i, node := range fixture.Nodes {
		op, err := pgx.Connect(ctx, node.MigrationDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = op.Close(context.Background()) })
		if _, err = op.Exec(ctx, "SET ROLE mp_media_owner"); err != nil {
			t.Fatal(err)
		}
		restore := recovery.RestoreTarget{
			ID: uuid.NewString(), Epoch: set.MediaBinding().TargetEpoch, Owner: "media",
			SourceDatabase: "original_media", TargetDatabase: op.Config().Database,
			DatabaseID: manifest.Databases[i].Shard.DatabaseID, Snapshot: recovery.Fence{SetID: manifest.ID, Epoch: 2},
		}
		if _, err = op.Exec(ctx, "REVOKE CONNECT ON DATABASE "+pgx.Identifier{restore.TargetDatabase}.Sanitize()+" FROM mp_media_runtime"); err != nil {
			t.Fatal(err)
		}
		if err = recovery.PrepareRestore(ctx, op, restore); err != nil {
			t.Fatal(err)
		}
		inTx := func(run func(pgx.Tx) error) error { return recovery.InRestoreTx(ctx, op, restore, run) }
		target := wire.StorageTarget{RestoreID: restore.ID, SourceBucket: manifest.Objects.SourceBucket,
			TargetBucket: manifest.Objects.ReplicaBucket, ReplicaID: manifest.Objects.ReplicaID}
		adopt := func() error {
			return inTx(func(tx pgx.Tx) error { return postgres.AdoptRestoreReplica(ctx, tx, target, set, evidence) })
		}
		if err = adopt(); err == nil {
			t.Fatal("warm objects adopted before privacy replay")
		}
		// Keep an older verified object in the signed inventory, but forbid it
		// in the restored active set after the replay applies a deletion.
		var purged *string
		if i == 0 {
			if err = inTx(func(tx pgx.Tx) error {
				return tx.QueryRow(ctx, `UPDATE app.blob_objects SET state='DELETED',deleted_at=now(),
    delete_claim=gen_random_uuid()
WHERE id=(SELECT id FROM app.blob_objects ORDER BY id LIMIT 1) RETURNING id::text`).Scan(&purged)
			}); err != nil {
				t.Fatal(err)
			}
		}
		journal := testkit.PrivacyManifest(t)
		if err = recovery.StartReplay(ctx, op, restore, journal); err != nil {
			t.Fatal(err)
		}
		if err = recovery.FinishReplay(ctx, op, restore, journal); err != nil {
			t.Fatal(err)
		}
		sectionPath := replicaSectionPath(evidence, manifest.ID, node.ID)
		if i == 0 {
			altered := append(bytes.Clone(parts[i]), '\n')
			writeReplicaData(t, sectionPath, altered)
			if err = adopt(); err == nil {
				t.Fatal("changed replica evidence accepted")
			}
			var count int
			if err = op.QueryRow(ctx, "SELECT count(*) FROM app.restore_objects WHERE restore_id=$1", restore.ID).Scan(&count); err != nil || count != 0 {
				t.Fatal("invalid inventory left a partial restore", err)
			}
			writeReplicaData(t, sectionPath, parts[i])
		}
		if err = adopt(); err != nil {
			t.Fatal("adopt signed object inventory", err)
		}
		if err = adopt(); err != nil {
			t.Fatal("retry changed adopted state", err)
		}
		if err = inTx(func(tx pgx.Tx) error {
			_, err := postgres.ClaimRestoreWrite(ctx, tx, target, wire.Object{BlobID: small})
			return err
		}); err == nil {
			t.Fatal("warm target admitted a new write")
		}
		if purged != nil {
			var key string
			if err = op.QueryRow(ctx, "SELECT object_key FROM app.blob_objects WHERE id=$1", *purged).Scan(&key); err != nil || target.OwnsKey(*purged, key) {
				t.Fatal("privacy replay object was adopted", err)
			}
		}
		var phase string
		err = op.QueryRow(ctx, "SELECT phase FROM runtime.recovery_barrier WHERE singleton").Scan(&phase)
		if err != nil || phase != "RESTORING" {
			t.Fatal("adoption opened runtime barrier", err)
		}
		plan := wire.ActivationPlan{Storage: target, Layout: &wire.ActivationLayout{
			SourceEpoch: binding.SourceEpoch, ManifestSHA256: binding.Digest, Successor: next,
		}}
		if err = inTx(func(tx pgx.Tx) error {
			var err error
			plan.Stamp, err = recovery.CurrentStamp(ctx, tx)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		rebind := func() error {
			return inTx(func(tx pgx.Tx) error { return postgres.RebindRestoreReplication(ctx, tx, plan) })
		}
		if err = rebind(); err == nil {
			t.Fatal("replication rotated before transfer reconciliation")
		}
		if err = inTx(func(tx pgx.Tx) error { return postgres.ReconcileRestoreTransfers(ctx, tx, target) }); err != nil {
			t.Fatal("reconcile transfer state", err)
		}
		if err = rebind(); err != nil {
			t.Fatal("rebind closed replica", err)
		}
		if err = rebind(); err != nil {
			t.Fatal("retry replaced replica binding", err)
		}
		plan.Layout.Successor.ID = uuid.NewString()
		if err = rebind(); err == nil {
			t.Fatal("another successor replaced an existing binding")
		}
		if err = adopt(); err != nil {
			t.Fatal("adoption lost its receipt after rebind", err)
		}
		var preserved bool
		if err = op.QueryRow(ctx, `SELECT t.replica_id=$1 AND t.recovery_epoch=$2 AND t.phase='READY'
    AND p.after_id IS NULL AND NOT p.complete
    AND EXISTS(SELECT 1 FROM app.object_replication_jobs WHERE replica_id=$3 AND state='COPIED')
FROM app.object_replication_target t JOIN app.object_replication_progress p USING(replica_id)
WHERE t.singleton`, next.ID, binding.TargetEpoch, target.ReplicaID).Scan(&preserved); err != nil || !preserved {
			t.Fatal("rebind discarded receipts or seed state", err)
		}
		if i == 1 {
			var key, owner string
			if err = op.QueryRow(ctx, "SELECT object_key,owner_id::text FROM app.blob_objects WHERE id=$1", small).Scan(&key, &owner); err != nil {
				t.Fatal(err)
			}
			verifyPinnedRead(t, cfg, s3Client, target, next, small, owner, key)
		}
	}
}

// Look up the active reference from SQL and exercise the real S3 client when
// the exact same physical key has a newer version and then loses the old one.
func verifyPinnedRead(t *testing.T, cfg s3store.Config, client *s3.Client, target wire.StorageTarget, next wire.ReplicationTarget, id, owner, locator string) {
	t.Helper()
	ctx := t.Context()
	key, _, pinned, valid := wire.SplitReplicaKey(locator)
	if !pinned || !valid || key != target.Key(id) || !target.OwnsKey(id, locator) {
		t.Fatal("SQL reference did not bind an S3 version")
	}
	store := s3store.New(cfg)
	replacement := []byte("newer unrelated version")
	if err := store.Put(ctx, key, "application/octet-stream", bytes.NewReader(replacement), int64(len(replacement))); err != nil {
		t.Fatal(err)
	}
	expected := "new confirmed object"
	head, err := store.Head(ctx, locator)
	if err != nil || head.Bytes != int64(len(expected)) {
		t.Fatal("HEAD returned the latest version", head, err)
	}
	body, _, err := store.Read(ctx, locator, "bytes=0-2")
	if err != nil {
		t.Fatal(err)
	}
	got, readErr := io.ReadAll(body)
	if err = body.Close(); err != nil || readErr != nil || string(got) != expected[:3] {
		t.Fatal("range read did not return the pinned version", string(got), readErr, err)
	}
	nextStorage := cfg
	nextStorage.S3Bucket = next.Bucket
	copier := s3store.NewReplicationCopier(cfg, nextStorage)
	defer copier.Close()
	sum := sha256.Sum256([]byte(expected))
	receipt, err := copier.Copy(ctx, replication.Candidate{BlobID: id, OwnerID: owner, Key: locator,
		SHA256: hex.EncodeToString(sum[:]), MIME: "application/octet-stream", LeaseToken: uuid.NewString(),
		Bytes: int64(len(expected)), Target: next})
	if err != nil || receipt.VersionID == "" || receipt.SHA256 != hex.EncodeToString(sum[:]) {
		t.Fatal("copy after promotion did not preserve the pinned source version", err)
	}
	if err = store.Delete(ctx, locator); err != nil {
		t.Fatal(err)
	}
	if _, err = store.Head(ctx, locator); fault.Code(err) != "resource_not_found" {
		t.Fatal("missing pinned version did not fail closed", err)
	}
	latest, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &cfg.S3Bucket, Key: &key})
	if err != nil || latest.ContentLength == nil || *latest.ContentLength != int64(len(replacement)) {
		t.Fatal("version deletion altered latest bytes", err)
	}
}

func signedReplicaFixture(t *testing.T, directory string, m recoveryset.Manifest, parts [][]byte) recoveryset.Verified {
	t.Helper()
	cut := time.Now().UTC().Truncate(time.Second)
	m.Version, m.TargetEpoch, m.BackupBucket = recoveryset.Version, uuid.NewString(), "protected-fixture-backup"
	m.SourceRegion, m.TargetRegion, m.CutAt, m.SealedAt = "ru-6", "ru-1", cut, cut.Add(time.Minute)
	m.Objects.VerifiedAt = cut
	prefix := "recovery/" + m.ID + "/"
	describe := func(relative string, data []byte) recoveryset.Object {
		sum := sha256.Sum256(data)
		return recoveryset.Object{Key: prefix + relative, SHA256: hex.EncodeToString(sum[:]), Bytes: uint64(len(data))}
	}
	for i, d := range m.Databases {
		rows := parts[i]
		var footer recoveryset.InventoryRecord
		last := bytes.Split(bytes.TrimSuffix(rows, []byte{10}), []byte{10})
		if err := json.Unmarshal(last[len(last)-1], &footer); err != nil || footer.Totals == nil {
			t.Fatal("fixture inventory footer", err)
		}
		object := describe("objects/"+d.Shard.ID+"/inventory.jsonl", rows)
		writeReplicaData(t, filepath.Join(directory, object.Key), rows)
		m.Objects.Sections = append(m.Objects.Sections, recoveryset.MediaSection{Shard: d.Shard, File: object, Total: *footer.Totals})
	}
	// The other owners' data is neither opened nor restored in this Media test.
	for _, service := range []string{"archives", "discovery", "identity", "memories"} {
		m.Databases = append(m.Databases, recoveryset.Database{Shard: recoveryset.Shard{Service: service, ID: "shard-a", DatabaseID: uuid.NewString()}})
	}
	slices.SortFunc(m.Databases, func(a, b recoveryset.Database) int {
		return strings.Compare(a.Shard.Service+"/"+a.Shard.ID, b.Shard.Service+"/"+b.Shard.ID)
	})
	top := recoveryset.Topology{Version: recoveryset.Version, SourceEpoch: m.SourceEpoch, KeyIDs: []string{"fixture-key"}}
	meta := []byte("metadata outside the scope of the Media component test")
	for i := range m.Databases {
		d := &m.Databases[i]
		top.Shards = append(top.Shards, d.Shard)
		d.ServerName = d.Shard.Service + "-" + d.Shard.ID
		d.DestinationPrefix = "postgres/" + d.ServerName
		d.SystemID, d.BackupID = "12345", cut.Add(-time.Hour).Format("20060102T150405")
		d.BackupStoppedAt = cut.Add(-time.Hour)
		d.BackupInfo = describe("postgres/"+d.Shard.Service+"/"+d.Shard.ID+"/backup.info", meta)
		d.RestorePoint, d.Timeline = "mp_set_"+strings.ReplaceAll(m.ID, "-", ""), 1
		d.TargetLSN, d.WALThroughLSN, d.WALThroughAt = "0/1234", "0/2345", cut
	}
	m.Keys = recoveryset.Keys{Archive: describe("keys/escrow.age", meta), Format: "age-v1", IDs: top.KeyIDs, VerifiedAt: cut}
	m.Journal = recoveryset.Journal{LedgerID: uuid.NewString(), Epoch: 1, Cut: describe("journal/cut.json", meta),
		Manifest: describe("journal/manifest.jsonl", meta), Regions: []string{"ru-1", "ru-6"}, VerifiedAt: cut}
	m.Fence = recoveryset.Fence{Infrastructure: describe("fence/control-plane.json", meta), WitnessCut: m.Journal.Cut, CompletedAt: cut}
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := recoveryset.Seal(m, top, cut, "fixture-signer", private)
	if err != nil {
		t.Fatal(err)
	}
	verified, err := recoveryset.VerifySigned(signed, top, cut, "fixture-signer", public)
	if err != nil {
		t.Fatal(err)
	}
	return verified
}

func replicaSectionPath(directory, set, shard string) string {
	return filepath.Join(directory, "recovery", set, "objects", shard, "inventory.jsonl")
}

func writeReplicaData(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}
