//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/economy"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/s3store"
	"memoryplanet/media/internal/storage"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func inventoryObjectStore(t *testing.T) *s3store.Store {
	t.Helper()
	path := os.Getenv("MP_TEST_OBJECT_STORE")
	if path == "" {
		t.Skip("run the isolated object-store phase of tools/integration/shards.py")
	}
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 || info.Size() > 16384 {
		t.Fatal("private object-store fixture manifest required")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal("object-store fixture unavailable")
	}
	var cfg struct {
		Endpoint string `json:"endpoint"`
		Region   string `json:"region"`
		Bucket   string `json:"bucket"`
		Access   string `json:"access_key"`
		Secret   string `json:"secret_key"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var extra any
	if decoder.Decode(&cfg) != nil || decoder.Decode(&extra) != io.EOF {
		t.Fatal("invalid object-store fixture")
	}
	endpoint, err := url.Parse(cfg.Endpoint)
	if err != nil || endpoint.Scheme != "http" || endpoint.Hostname() != "127.0.0.1" || endpoint.Port() == "" || endpoint.User != nil || endpoint.Path != "" || endpoint.RawQuery != "" || endpoint.Fragment != "" || cfg.Region != "fixture" || !strings.HasPrefix(cfg.Bucket, "fixture-") || cfg.Access == "" || cfg.Secret == "" {
		t.Fatal("object-store fixture must be private and loopback-only")
	}
	return s3store.New(s3store.Config{S3Endpoint: cfg.Endpoint, S3PublicEndpoint: cfg.Endpoint, S3Region: cfg.Region, S3Bucket: cfg.Bucket, S3AccessKey: cfg.Access, S3SecretKey: cfg.Secret})
}

type observedInventoryObjects struct {
	blob.Store
	check func()
}

func (b observedInventoryObjects) Objects(ctx context.Context, cursor string) (blob.ObjectPage, error) {
	b.check()
	return b.Store.Objects(ctx, cursor)
}
func (b observedInventoryObjects) MultipartPage(ctx context.Context, cursor string) (blob.MultipartPage, error) {
	b.check()
	return b.Store.MultipartPage(ctx, cursor)
}
func (b observedInventoryObjects) ExactMultiparts(ctx context.Context, key string) ([]blob.Multipart, error) {
	b.check()
	return b.Store.ExactMultiparts(ctx, key)
}
func (b observedInventoryObjects) Abort(ctx context.Context, key, id string) error {
	b.check()
	return b.Store.Abort(ctx, key, id)
}
func (b observedInventoryObjects) Delete(ctx context.Context, key string) error {
	b.check()
	return b.Store.Delete(ctx, key)
}
func (b observedInventoryObjects) Head(ctx context.Context, key string) (blob.Info, error) {
	b.check()
	return b.Store.Head(ctx, key)
}

func TestRoutedMediaInventoryWithObjectStore(t *testing.T) {
	ctx := t.Context()
	sql := testkit.SQLShards(t, "mp_media_inventory")
	objects := inventoryObjectStore(t)
	catalog, router := mediaRouterWithLimit(t, sql, 4)
	repository, err := postgres.NewRoutedInventory(router)
	if err != nil {
		t.Fatal(err)
	}
	admins := []*pgx.Conn{}
	dsns := map[string]string{}
	for _, node := range sql.Nodes {
		admin, err := pgx.Connect(ctx, node.AdminDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = admin.Close(context.Background()) })
		admins = append(admins, admin)
		dsns[node.ID] = node.MigrationDSN
	}
	if err := shards.InitializeControl(ctx, catalog, dsns, func(context.Context, pgx.Tx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	owner := mediaOwner(t, catalog, "shard-b")
	status := mediaStatus(owner)
	if err := repository.Provision(ctx, provisionMediaFixture(status, sql.Epoch), status); err != nil {
		t.Fatal(err)
	}
	body := []byte("retired physical object")
	originalID, canonicalID, liveID := uuid.NewString(), uuid.NewString(), uuid.NewString()
	legacyKey := "restore/" + uuid.NewString() + "/blobs/" + originalID
	canonicalKey := "originals/" + owner + "/" + canonicalID
	liveKey := "originals/" + owner + "/" + liveID
	unknownKey := "originals/" + owner + "/" + uuid.NewString()
	neighborKey := legacyKey + "/unrelated"
	put := func(key string) {
		t.Helper()
		if err := objects.Put(ctx, key, "application/octet-stream", bytes.NewReader(body), int64(len(body))); err != nil {
			t.Fatal("S3 PUT", err)
		}
	}
	read := func(key string) {
		t.Helper()
		r, _, err := objects.Read(ctx, key, "")
		if err != nil {
			t.Fatal("retained S3 object unavailable", err)
		}
		actual, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil || !bytes.Equal(actual, body) {
			t.Fatal("retained object changed", err)
		}
	}
	absent := func(key string) {
		t.Helper()
		if _, err := objects.Head(ctx, key); fault.Code(err) != "resource_not_found" {
			t.Fatal("retired bytes still present", err)
		}
	}
	seed := func(id, key, state string, accounted int64) {
		t.Helper()
		var token any
		if state != "AVAILABLE" {
			token = uuid.NewString()
		}
		if _, err := admins[1].Exec(ctx, `INSERT INTO app.blob_objects(id,owner_id,purpose,object_key,state,expected_bytes,actual_bytes,accounted_bytes,recovery_epoch,delete_claim,deleted_at)
            VALUES($1,$2,'ORIGINAL',$3,$4,$5,$5,$6,$7,$8,CASE WHEN $4='DELETED' THEN clock_timestamp() END)`, id, owner, key, state, len(body), accounted, sql.Epoch, token); err != nil {
			t.Fatal(err)
		}
	}
	seed(originalID, legacyKey, "DELETE_CLAIMED", int64(len(body)))
	seed(canonicalID, canonicalKey, "DELETED", 0)
	seed(liveID, liveKey, "AVAILABLE", int64(len(body)))
	if _, err := admins[1].Exec(ctx, `UPDATE app.storage_accounts SET committed_bytes=$2 WHERE owner_id=$1`, owner, 2*len(body)); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{legacyKey, canonicalKey, liveKey, unknownKey, neighborKey} {
		put(key)
	}
	for _, key := range []string{legacyKey, legacyKey, canonicalKey, liveKey, neighborKey} {
		if _, err := objects.CreateMultipart(ctx, key, "application/octet-stream"); err != nil {
			t.Fatal("S3 multipart admission", err)
		}
	}
	checks := 0
	observed := observedInventoryObjects{Store: objects, check: func() {
		for _, db := range admins {
			var roots int
			if err := db.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database()
                AND usename='mp_media_runtime' AND state IN ('active','idle in transaction','idle in transaction (aborted)')`).Scan(&roots); err != nil || roots != 0 {
				t.Fatal("SQL root retained during physical S3 operation", roots, err)
			}
		}
		checks++
	}}
	reconciler := storage.Reconciler{Repository: repository, Blobs: observed, Safety: economy.DeletionGuard{Repository: repository, Blobs: observed}}
	if err := reconciler.Once(ctx, "RETIRED"); err != nil {
		t.Fatal("owner-qualified physical repair", err)
	}
	absent(legacyKey)
	absent(canonicalKey)
	if pending, err := objects.ExactMultiparts(ctx, legacyKey); err != nil || len(pending) != 0 {
		t.Fatal("legacy multipart leaked", pending, err)
	}
	for _, key := range []string{liveKey, unknownKey, neighborKey} {
		read(key)
	}
	if pending, err := objects.ExactMultiparts(ctx, neighborKey); err != nil || len(pending) != 1 {
		t.Fatal("prefix neighbor multipart was touched", pending, err)
	}
	usage := func() {
		t.Helper()
		var committed int64
		if err := admins[1].QueryRow(ctx, `SELECT committed_bytes FROM app.storage_accounts WHERE owner_id=$1`, owner).Scan(&committed); err != nil || committed != int64(len(body)) {
			t.Fatal("physical cleanup changed quota more than once", committed, err)
		}
	}
	usage()
	put(canonicalKey)
	if _, err := objects.CreateMultipart(ctx, canonicalKey, "application/octet-stream"); err != nil {
		t.Fatal(err)
	}
	// The complete bucket scan must preserve unknown and live canonical keys.
	if err := reconciler.Once(ctx, "OBJECTS"); err != nil {
		t.Fatal("S3 inventory", err)
	}
	if err := reconciler.Once(ctx, "MULTIPARTS"); err != nil {
		t.Fatal("S3 multipart inventory", err)
	}
	for _, key := range []string{liveKey, unknownKey, neighborKey} {
		read(key)
	}
	absent(canonicalKey)
	if pending, err := objects.ExactMultiparts(ctx, canonicalKey); err != nil || len(pending) != 0 {
		t.Fatal("canonical negative multipart leaked", pending, err)
	}
	for _, key := range []string{liveKey, neighborKey} {
		if pending, err := objects.ExactMultiparts(ctx, key); err != nil || len(pending) != 1 {
			t.Fatal("live or unknown multipart was aborted", pending, err)
		}
	}
	// Simulate actual remote I/O completing after the first deletion. Permanent
	// owner-qualified negatives repair it even though this key has no owner hint.
	put(legacyKey)
	if _, err := objects.CreateMultipart(ctx, legacyKey, "application/octet-stream"); err != nil {
		t.Fatal(err)
	}
	if _, err := admins[1].Exec(ctx, `UPDATE app.blob_objects SET inventory_due_at='-infinity' WHERE id=$1`, originalID); err != nil {
		t.Fatal(err)
	}
	if err := reconciler.Once(ctx, "RETIRED"); err != nil {
		t.Fatal("late legacy object repair", err)
	}
	absent(legacyKey)
	usage()
	if pending, err := objects.ExactMultiparts(ctx, legacyKey); err != nil || len(pending) != 0 {
		t.Fatal("late legacy multipart leaked", pending, err)
	}
	for _, key := range []string{liveKey, unknownKey, neighborKey} {
		read(key)
	}
	if checks == 0 {
		t.Fatal("physical operations were not observed")
	}
	t.Log("Real S3 PUT/GET/DELETE/HEAD and multipart creation/abort checked with routed owner SQL, late legacy writes, preserved live/unknown neighbors and exact-once quota settlement; not a full Media API/codec process test")
}
