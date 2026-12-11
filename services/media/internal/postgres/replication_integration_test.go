//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/replication"
	"memoryplanet/media/internal/s3store"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/recoveryset"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
	"time"
)

func TestRoutedMediaReplication(t *testing.T) {
	ctx := t.Context()
	fixture := testkit.SQLShards(t, "mp_media")
	catalog, router := mediaRouterWithLimit(t, fixture, 4)
	metadataPath := os.Getenv("MP_TEST_WITNESS_STORE")
	if metadataPath == "" {
		t.Skip("run the isolated media replication fixture")
	}
	raw, err := os.ReadFile(metadataPath)
	if err != nil {
		t.Fatal(err)
	}
	var store struct {
		Endpoint string `json:"endpoint"`
		Region   string `json:"region"`
		Bucket   string `json:"bucket"`
		Access   string `json:"access_key"`
		Secret   string `json:"secret_key"`
	}
	if json.Unmarshal(raw, &store) != nil || !strings.HasPrefix(store.Endpoint, "https://127.0.0.1:") {
		t.Fatal("loopback TLS store required")
	}
	bootstrap := s3.NewFromConfig(aws.Config{Region: store.Region, Credentials: credentials.NewStaticCredentialsProvider(store.Access, store.Secret, ""), RetryMaxAttempts: 1, HTTPClient: &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13}}}}, func(o *s3.Options) { o.BaseEndpoint = &store.Endpoint; o.UsePathStyle = true })
	destination := store.Bucket + "-replica"
	if _, err = bootstrap.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &destination}); err != nil {
		t.Fatal(err)
	}
	for _, bucket := range []string{store.Bucket, destination} {
		if _, err = bootstrap.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{Bucket: aws.String(bucket), VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled}}); err != nil {
			t.Fatal(err)
		}
	}
	sourceConfig := s3store.Config{S3Endpoint: store.Endpoint, S3PublicEndpoint: store.Endpoint, S3Region: store.Region, S3Bucket: store.Bucket, S3AccessKey: store.Access, S3SecretKey: store.Secret}
	targetConfig := sourceConfig
	targetConfig.S3Bucket = destination
	copier := s3store.NewReplicationCopier(sourceConfig, targetConfig)
	defer copier.Close()
	source := s3store.New(sourceConfig)
	admins := []*pgx.Conn{}
	spec := shards.Spec{Format: 1, Service: "media", MapVersion: 1, RecoveryEpoch: fixture.Epoch, ControlShard: "shard-a", Shards: []shards.Endpoint{{ID: "shard-a", DSNFile: "a.dsn"}, {ID: "shard-b", DSNFile: "b.dsn"}}, Placements: []shards.Placement{{First: 0, Last: 2047, ShardID: "shard-a", Generation: 1}, {First: 2048, Last: 4095, ShardID: "shard-b", Generation: 1}}}
	directory := t.TempDir()
	for i, node := range fixture.Nodes {
		if err = migrations.Apply(ctx, node.MigrationDSN); err != nil {
			t.Fatal(err)
		}
		if err = shards.Initialize(ctx, node.MigrationDSN, catalog, node.ID); err != nil {
			t.Fatal(err)
		}
		db, err := pgx.Connect(ctx, node.AdminDSN)
		if err != nil {
			t.Fatal(err)
		}
		admins = append(admins, db)
		t.Cleanup(func() { _ = db.Close(context.Background()) })
		if err = os.WriteFile(filepath.Join(directory, spec.Shards[i].DSNFile), []byte(node.MigrationDSN), 0600); err != nil {
			t.Fatal(err)
		}
	}
	data, _ := json.Marshal(spec)
	catalogPath := filepath.Join(directory, "catalog.json")
	if err = os.WriteFile(catalogPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	migrationCatalog, folder, err := shards.Load(catalogPath)
	if err != nil {
		t.Fatal(err)
	}
	target := replication.Target{ID: uuid.NewString(), Epoch: fixture.Epoch, SourceBucket: store.Bucket, Bucket: destination}
	repository, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	owners := []string{mediaOwner(t, catalog, "shard-a"), mediaOwner(t, catalog, "shard-b")}
	for _, owner := range owners {
		status := mediaStatus(owner)
		if err = repository.Provision(ctx, provisionMediaFixture(status, fixture.Epoch), status); err != nil {
			t.Fatal(err)
		}
	}
	seed := func(index int, payload []byte) string {
		t.Helper()
		id := uuid.NewString()
		key := "owners/" + owners[index] + "/" + id
		sum := sha256.Sum256(payload)
		hash := hex.EncodeToString(sum[:])
		if err := source.Put(ctx, key, "application/octet-stream", bytes.NewReader(payload), int64(len(payload))); err != nil {
			t.Fatal(err)
		}
		if _, err := admins[index].Exec(ctx, `INSERT INTO app.blob_objects(id,owner_id,purpose,object_key,state,expected_bytes,actual_bytes,sha256,mime,recovery_epoch)
    VALUES($1,$2,'ORIGINAL',$3,'AVAILABLE',$4,$4,$5,'application/octet-stream',$6)`, id, owners[index], key, len(payload), hash, fixture.Epoch); err != nil {
			t.Fatal(err)
		}
		return id
	}
	large := seed(0, bytes.Repeat([]byte("a"), 9<<20))
	if err = postgres.InitializeReplication(ctx, migrationCatalog, folder, target); err != nil {
		t.Fatal(err)
	}
	if err = postgres.InitializeReplication(ctx, migrationCatalog, folder, target); err != nil {
		t.Fatal("repeat changed target", err)
	}
	wrong := target
	wrong.Bucket += "-other"
	if err = postgres.InitializeReplication(ctx, migrationCatalog, folder, wrong); err == nil {
		t.Fatal("target silently reinterpreted")
	}
	queue, err := postgres.NewRoutedReplication(router)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = queue.Backfill(ctx, target); err != nil {
			t.Fatal(err)
		}
	}
	claim := func(id string) *replication.Candidate {
		t.Helper()
		candidate, err := queue.Claim(ctx, target)
		if err != nil || candidate == nil || candidate.BlobID != id {
			t.Fatal("missing candidate", id, candidate, err)
		}
		for _, db := range admins {
			var held bool
			if err = db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE usename='mp_media_runtime' AND xact_start IS NOT NULL AND datname=current_database())`).Scan(&held); err != nil || held {
				t.Fatal("SQL held across copy", held, err)
			}
		}
		return candidate
	}
	first := claim(large)
	receipt, err := copier.Copy(ctx, *first)
	if err != nil {
		t.Fatal("real multipart copy", err)
	}
	repeated, err := copier.Copy(ctx, *first)
	if err != nil || repeated != receipt {
		t.Fatal("lost ACK created another version", err)
	}
	if err = queue.Finish(ctx, *first, receipt); err != nil {
		t.Fatal(err)
	}
	if err = queue.Finish(ctx, *first, receipt); err != nil {
		t.Fatal("retained completion receipt not repeatable", err)
	}
	versions, err := bootstrap.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: &destination, Prefix: aws.String(target.Key(large))})
	if err != nil || len(versions.Versions) != 1 {
		t.Fatal("retry overwrote immutable object", err)
	}
	small := seed(1, []byte("new confirmed object"))
	old := claim(small)
	if _, err = admins[1].Exec(ctx, `UPDATE app.object_replication_jobs SET lease_until=clock_timestamp()-interval '1 second',due_at=clock_timestamp()-interval '1 second' WHERE blob_id=$1`, small); err != nil {
		t.Fatal(err)
	}
	newer := claim(small)
	if old.LeaseToken == newer.LeaseToken {
		t.Fatal("lease token reused")
	}
	copied, err := copier.Copy(ctx, *newer)
	if err != nil {
		t.Fatal(err)
	}
	if err = queue.Finish(ctx, *old, copied); err == nil {
		t.Fatal("stale lease completed")
	}
	if err = queue.Finish(ctx, *newer, copied); err != nil {
		t.Fatal(err)
	}
	retired := seed(0, []byte("retired during external copy"))
	pending := claim(retired)
	retiredReceipt, err := copier.Copy(ctx, *pending)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = admins[0].Exec(ctx, `UPDATE app.blob_objects SET state='RETIRED',retirement_id=$2 WHERE id=$1`, retired, uuid.NewString()); err != nil {
		t.Fatal(err)
	}
	if err = queue.Finish(ctx, *pending, retiredReceipt); err != nil {
		t.Fatal(err)
	}
	var skipped bool
	if err = admins[0].QueryRow(ctx, `SELECT state='SKIPPED' AND version_id IS NULL FROM app.object_replication_jobs WHERE blob_id=$1`, retired).Scan(&skipped); err != nil || !skipped {
		t.Fatal("retired object certified current", err)
	}
	if _, err = admins[0].Exec(ctx, `UPDATE app.blob_objects SET state='AVAILABLE',retirement_id=NULL WHERE id=$1`, retired); err != nil {
		t.Fatal(err)
	}
	resurrected := claim(retired)
	if err = queue.Retry(ctx, *resurrected); err != nil {
		t.Fatal(err)
	}
	// The runtime has no authority to alter the target or job payload.
	if err = router.WithOwner(ctx, owners[0], func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		_, e := tx.Exec(ctx, `UPDATE app.object_replication_target SET target_bucket='wrong'`)
		return e
	}); err == nil {
		t.Fatal("runtime could change destination")
	}
	if err = router.WithOwner(ctx, owners[0], func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		_, e := tx.Exec(ctx, `UPDATE app.object_replication_jobs SET object_key='changed' WHERE blob_id=$1`, large)
		return e
	}); err == nil {
		t.Fatal("runtime could change immutable job")
	}
	stale := *first
	stale.SHA256 = strings.Repeat("f", 64)
	if _, err = copier.Copy(ctx, stale); !errors.Is(err, replication.ErrIntegrity) {
		t.Fatal("wrong destination bytes were overwritten or accepted", err)
	}
	setID := uuid.NewString()
	var inventory bytes.Buffer
	if err = postgres.ExportReplicationInventory(ctx, migrationCatalog, folder, "shard-a", setID, &inventory); err == nil {
		t.Fatal("open primary exported a recovery inventory")
	}
	for _, db := range admins {
		if _, err = recovery.Change(ctx, db, recovery.Fence{SetID: setID, Epoch: 1}, true); err != nil {
			t.Fatal(err)
		}
	}
	if err = postgres.ExportReplicationInventory(ctx, migrationCatalog, folder, "shard-a", setID, &inventory); err == nil {
		t.Fatal("required object without a receipt was accepted")
	}
	for _, db := range admins {
		if _, err = recovery.Change(ctx, db, recovery.Fence{SetID: setID, Epoch: 1}, false); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = admins[0].Exec(ctx, `UPDATE app.object_replication_jobs SET due_at=clock_timestamp()-interval '1 second' WHERE blob_id=$1`, retired); err != nil {
		t.Fatal(err)
	}
	finalJob := claim(retired)
	if err = queue.Finish(ctx, *finalJob, retiredReceipt); err != nil {
		t.Fatal(err)
	}
	inventory.Reset()
	setID = uuid.NewString()
	manifest := recoveryset.Manifest{ID: setID, SourceEpoch: fixture.Epoch, Objects: recoveryset.Objects{ReplicaID: target.ID, SourceBucket: target.SourceBucket, ReplicaBucket: target.Bucket, TotalBytes: uint64(receipt.Bytes + copied.Bytes + retiredReceipt.Bytes), Count: 3, VerifiedAt: time.Now()}}
	sections := make([][]byte, 0, len(fixture.Nodes))
	for index, node := range fixture.Nodes {
		status, err := recovery.Change(ctx, admins[index], recovery.Fence{SetID: setID, Epoch: 2}, true)
		if err != nil {
			t.Fatal(err)
		}
		manifest.Databases = append(manifest.Databases, recoveryset.Database{Shard: recoveryset.Shard{Service: "media", ID: node.ID, DatabaseID: status.DatabaseID}})
		var part bytes.Buffer
		if err = postgres.ExportReplicationInventory(ctx, migrationCatalog, folder, node.ID, setID, &part); err != nil {
			t.Fatal("export closed Media primary", err)
		}
		sections = append(sections, part.Bytes())
		inventory.Write(part.Bytes())
	}
	if err = manifest.VerifyMediaInventory(ctx, bytes.NewReader(inventory.Bytes())); err != nil {
		t.Fatal("restoration manifest rejected actual SQL receipts", err)
	}
	manifest.Objects.Count--
	if err = manifest.VerifyMediaInventory(ctx, bytes.NewReader(inventory.Bytes())); err == nil {
		t.Fatal("partial count accepted")
	}
	manifest.Objects.Count++
	router.Close()
	t.Run("restore pinned versions", func(t *testing.T) {
		checkPinnedReplicaRestore(t, fixture, targetConfig, bootstrap, manifest, sections, small)
	})
	t.Log("Actual two-primary owner queue, seed+future trigger, S3 TLS single/multipart, read-back SHA/version, lease replacement and unchanged retries passed")
}
