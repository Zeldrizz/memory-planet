package recoveryset

import (
	"bytes"
	"net/url"
	"strings"
	"testing"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/shards"
)

func TestRestoredCatalogueKeepsPhysicalPlacementAndUsesNewTLSNames(t *testing.T) {
	stamp := wire.Stamp{RestoreID: uuid.NewString(), SnapshotID: uuid.NewString(), Epoch: uuid.NewString()}
	namespace := RecoveryClusterValues{SetID: stamp.SnapshotID}.Namespace()
	source, err := shards.NewCatalog(shards.Spec{
		Format: 1, MapVersion: 4, Service: "media", RecoveryEpoch: uuid.NewString(), ControlShard: "media-01",
		Shards: []shards.Endpoint{
			{ID: "media-00", DSNFile: "original-a.dsn"},
			{ID: "media-01", DSNFile: "original-b.dsn"},
		},
		Placements: []shards.Placement{
			{First: 0, Last: 2047, ShardID: "media-00", Generation: 2},
			{First: 2048, Last: 4095, ShardID: "media-01", Generation: 8},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	activated := []wire.ActivationShard{
		{Owner: "media", Shard: "media-00", Buckets: []wire.BucketSpan{{First: 0, Last: 2047, Generation: 2}}},
		{Owner: "media", Shard: "media-01", Buckets: []wire.BucketSpan{{First: 2048, Last: 4095, Generation: 8}}},
	}
	password := []byte("integration-token&:%only")
	secret, err := runtimeCatalogue(source, activated, stamp, namespace, password, []byte("test-ca"))
	if err != nil {
		t.Fatal(err)
	}
	if secret.Metadata["namespace"] != "memoryplanet-app" || secret.Metadata["name"] != "media-shards" {
		t.Fatal("Secret would not match an application mount")
	}
	catalog, err := shards.Parse(bytes.NewReader(secret.Data["catalog.json"]))
	if err != nil || catalog.Version() != 4 || catalog.ControlShard() != "media-01" || catalog.Epoch() != stamp.Epoch {
		t.Fatal("recovered catalogue does not retain the expected placement", err)
	}
	for i := 0; i < shards.BucketCount; i++ {
		before, _ := source.Bucket(i)
		after, _ := catalog.Bucket(i)
		if before != after {
			t.Fatal("placement moved bucket", i)
		}
	}
	for _, endpoint := range catalog.Endpoints() {
		address, err := url.Parse(string(secret.Data[endpoint.DSNFile]))
		if err != nil {
			t.Fatal("generated DSN cannot be parsed")
		}
		wantHost := "pg-" + endpoint.ID + "-pooler." + namespace + ".svc.cluster.local"
		pass, _ := address.User.Password()
		if address.Hostname() != wantHost || address.User.Username() != "mp_media_runtime" ||
			address.Path != "/mp_media_r_"+strings.ReplaceAll(stamp.RestoreID, "-", "") ||
			address.Query().Get("sslmode") != "verify-full" || endpoint.ConnectionMode != shards.TransactionPool ||
			pass != string(password) {
			t.Fatal("generated DSN did not bind the intended isolated pooler, role or TLS policy")
		}
	}
	if _, err := runtimeCatalogue(source, activated[:1], stamp, namespace, password, nil); err == nil {
		t.Fatal("catalogue built despite missing restored primary")
	}
	activated[1].Buckets[0].Generation++
	if _, err := runtimeCatalogue(source, activated, stamp, namespace, password, nil); err == nil {
		t.Fatal("catalogue built from stale bucket generation")
	}
}

func TestRuntimeCatalogueRejectsDifferentDestinationDatabase(t *testing.T) {
	stamp := wire.Stamp{
		RestoreID: uuid.NewString(), SnapshotID: uuid.NewString(), SnapshotEpoch: 2, Epoch: uuid.NewString(),
	}
	primary := wire.ActivationShard{Owner: "media", Shard: "media-00", SourceDatabaseID: uuid.NewString()}
	plan := wire.ActivationPlan{Stamp: stamp, Layout: &wire.ActivationLayout{
		Primaries: map[string]wire.ActivationShard{primary.Key(): primary},
	}}
	receipt := wire.ActivationReceipt{
		DatabaseName: restoredDatabaseName("media", stamp.RestoreID),
		DatabaseHost: restoredDatabaseHost(primary.Shard, RecoveryClusterValues{SetID: stamp.SnapshotID}.Namespace(), "rw"),
	}
	confirmed := map[string]wire.ActivationReceipt{primary.Key(): receipt}
	if err := checkRuntimeTargets(plan, confirmed); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"", "mp_media_other_restore"} {
		wrong := receipt
		wrong.DatabaseName = name
		confirmed[primary.Key()] = wrong
		if err := checkRuntimeTargets(plan, confirmed); err == nil {
			t.Fatal("missing or unrelated database name accepted")
		}
	}
	receipt.DatabaseHost = "pg-media-00-rw.memoryplanet-data.svc.cluster.local"
	confirmed[primary.Key()] = receipt
	if err := checkRuntimeTargets(plan, confirmed); err == nil {
		t.Fatal("original endpoint accepted despite matching database name")
	}
}
