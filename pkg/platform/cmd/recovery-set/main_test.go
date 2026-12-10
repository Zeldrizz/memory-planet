package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"memoryplanet/contracts/privacy"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recoveryset"
)

func TestOperatorSealVerifyAndNoClobber(t *testing.T) {
	directory := t.TempDir()
	if err := os.Chmod(directory, 0700); err != nil {
		t.Fatal(err)
	}
	write := func(name string, raw []byte) string {
		p := filepath.Join(directory, name)
		if err := os.WriteFile(p, raw, 0600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	writeJSON := func(name string, value any) string {
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return write(name, raw)
	}
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	privatePath := write("signer.pem", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: raw}))
	raw, err = x509.MarshalPKIXPublicKey(public)
	if err != nil {
		t.Fatal(err)
	}
	publicPath := write("public.pem", pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: raw}))
	cut := time.Date(2026, time.January, 2, 12, 0, 0, 0, time.UTC)
	manifest := recoveryset.Manifest{Version: 1, ID: uuid.NewString(), SourceEpoch: uuid.NewString(), TargetEpoch: uuid.NewString(), SourceRegion: "ru-6", TargetRegion: "ru-1", BackupBucket: "example-backups", CutAt: cut, SealedAt: cut.Add(10 * time.Minute)}
	topology := recoveryset.Topology{Version: 1, SourceEpoch: manifest.SourceEpoch, KeyIDs: []string{"journal/v1", "session/v1"}}
	object := func(key string, override ...[]byte) recoveryset.Object {
		relative := "recovery/" + manifest.ID + "/" + key
		path := filepath.Join(directory, relative)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		content := []byte("generated test evidence " + key)
		if len(override) > 0 {
			content = override[0]
		}
		if err := os.WriteFile(path, content, 0600); err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256(content)
		return recoveryset.Object{Key: relative, SHA256: hex.EncodeToString(digest[:]), Bytes: uint64(len(content))}
	}
	for _, owner := range []string{"archives", "discovery", "identity", "media", "memories"} {
		shard := recoveryset.Shard{Service: owner, ID: owner + "-00", DatabaseID: uuid.NewString()}
		topology.Shards = append(topology.Shards, shard)
		server := "pg-" + owner + "-00"
		manifest.Databases = append(manifest.Databases, recoveryset.Database{Shard: shard, SystemID: "1234", ServerName: server, DestinationPrefix: "postgres/" + server, BackupID: "20260102T100000", BackupInfo: object("postgres/" + owner + "/" + shard.ID + "/backup.info"), BackupStoppedAt: cut.Add(-time.Hour), RestorePoint: "mp_set_" + strings.ReplaceAll(manifest.ID, "-", ""), TargetLSN: "0/3000000", Timeline: 1, WALThroughLSN: "0/4000000", WALThroughAt: cut.Add(time.Minute)})
	}
	replicaID := uuid.NewString()
	media := manifest.Databases[3].Shard
	var inventory bytes.Buffer
	encoder := json.NewEncoder(&inventory)
	for _, record := range []recoveryset.InventoryRecord{
		{Kind: "header", Header: &recoveryset.MediaHeader{SetID: manifest.ID, SourceEpoch: manifest.SourceEpoch, ReplicaID: replicaID, ShardID: media.ID, DatabaseID: media.DatabaseID, Source: "example-media", Replica: "example-hot-replica"}},
		{Kind: "object", Object: &recoveryset.MediaObject{BlobID: uuid.NewString(), VersionID: "fixture-version", SHA256: strings.Repeat("a", 64), Bytes: 1}},
		{Kind: "end", Totals: &recoveryset.MediaTotals{Count: 1, Bytes: 1}},
	} {
		if err = encoder.Encode(record); err != nil {
			t.Fatal(err)
		}
	}
	manifest.Objects = recoveryset.Objects{ReplicaID: replicaID, SourceBucket: "example-media", ReplicaBucket: "example-hot-replica", Inventory: object("objects/inventory", inventory.Bytes()), Count: 1, TotalBytes: 1, VerifiedAt: cut.Add(time.Minute)}
	manifest.Keys = recoveryset.Keys{Archive: object("keys/escrow.age"), Format: "age-v1", IDs: topology.KeyIDs, VerifiedAt: cut.Add(time.Minute)}
	manifest.Journal = recoveryset.Journal{LedgerID: uuid.NewString(), Epoch: 1, Cut: object("journal/cut"), Manifest: object("journal/manifest"), Regions: []string{"ru-1", "ru-6"}, VerifiedAt: cut.Add(time.Minute)}
	manifest.Fence = recoveryset.Fence{Infrastructure: object("fence/cloud"), WitnessCut: manifest.Journal.Cut, CompletedAt: cut.Add(time.Minute)}
	topologyPath := writeJSON("topology.json", topology)
	manifestPath := writeJSON("manifest.json", manifest)
	signedPath := filepath.Join(directory, "signed.json")
	common := []string{"--evidence-dir", directory, "--topology", topologyPath, "--key-id", "operator-v1", "--incident-time", cut.Add(5 * time.Minute).Format(time.RFC3339)}
	seal := append([]string{"seal", "--input", manifestPath, "--key", privatePath, "--output", signedPath}, common...)
	var output bytes.Buffer
	if err = run(t.Context(), seal, &output); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), `"application_opened":false`) {
		t.Fatal("signing claimed activation", output.String())
	}
	if err = run(t.Context(), seal, &output); err == nil {
		t.Fatal("operator overwrote a sealed set")
	}
	output.Reset()
	verify := append([]string{"verify", "--input", signedPath, "--key", publicPath}, common...)
	if err = run(t.Context(), verify, &output); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), `"physical_restore_verified":false`) || !strings.Contains(output.String(), `"metadata_verified":true`) {
		t.Fatal("verification scope is wrong", output.String())
	}
	valuesPath := filepath.Join(directory, "restore-values.json")
	cutConfig := func(path string) string {
		return writeJSON("restore-config.json", struct {
			recoveryset.VerifyInput
			EvidenceDir string `json:"evidence_dir"`
		}{recoveryset.VerifyInput{ManifestPath: path, TopologyPath: topologyPath,
			PublicKey: publicPath, KeyID: "operator-v1", IncidentAt: cut.Add(5 * time.Minute)}, directory})
	}
	command := func(path string) error {
		return run(t.Context(), []string{"postgres-values", "--config", cutConfig(path), "--output", valuesPath}, &output)
	}
	if err = command(signedPath); err == nil {
		t.Fatal("legacy metadata permitted an isolated physical restore")
	}

	manifest.Version, manifest.BarrierEpoch = recoveryset.VerifiedPointVersion, 2
	digest := sha256.Sum256(nil)
	manifest.Journal.ReplayDigest = hex.EncodeToString(digest[:])
	raw, err = json.Marshal(privacy.ManifestPage{
		SnapshotID: uuid.NewString(), Digest: manifest.Journal.ReplayDigest, Items: []privacy.ManifestReceipt{},
	})
	if err != nil {
		t.Fatal(err)
	}
	manifest.Journal.Manifest = object("journal/recorded.jsonl", append(raw, '\n'))

	manifest.Objects.Inventory = recoveryset.Object{}
	manifest.Objects.Sections = []recoveryset.MediaSection{{
		Shard: media, File: object("objects/"+media.ID+"/inventory.jsonl", inventory.Bytes()),
		Total: recoveryset.MediaTotals{Count: 1, Bytes: 1},
	}}
	for i := range manifest.Databases {
		d := &manifest.Databases[i]
		point := recoveryset.DatabasePoint{
			Scope: recoveryset.CutScope{Shard: d.Shard, SourceEpoch: manifest.SourceEpoch,
				SetID: manifest.ID, BarrierEpoch: manifest.BarrierEpoch},
			FrozenAt: cut, MarkedAt: cut.Add(time.Second), SystemID: d.SystemID,
			Name: d.RestorePoint, LSN: d.TargetLSN, Segment: "000000010000000000000003", Timeline: d.Timeline,
		}
		data, err := json.Marshal(point)
		if err != nil {
			t.Fatal(err)
		}
		proof := object("postgres/"+d.Shard.Service+"/"+d.Shard.ID+"/point.json", data)
		d.CutProof = &proof
	}
	current := filepath.Join(directory, "recorded-set.json")
	currentManifest := writeJSON("current-manifest.json", manifest)
	if err = run(t.Context(), append([]string{"seal", "--input", currentManifest, "--key", privatePath, "--output", current}, common...), &output); err != nil {
		t.Fatal(err)
	}
	if err = command(current); err != nil {
		t.Fatal(err)
	}
	var values recoveryset.PostgresValues
	if err = recoveryset.DecodePrivate(valuesPath, &values); err != nil {
		t.Fatal(err)
	}
	restore := values.PostgreSQL
	if restore.Instances != 1 || restore.Backup.Enabled || restore.Synchronous ||
		len(restore.Recovery.Clusters) != len(manifest.Databases) || restore.Recovery.Namespace() == "" {
		t.Fatal("recovery values differ from closed source set")
	}
	entry := restore.Recovery.Clusters["pg-media-00"]
	if entry.BackupID != manifest.Databases[3].BackupID || entry.TargetName != manifest.Databases[3].RestorePoint ||
		entry.TargetTLI != manifest.Databases[3].Timeline || entry.DatabaseID != manifest.Databases[3].Shard.DatabaseID {
		t.Fatal("recovery target was changed when generating Helm values")
	}
	verifiedSet, err := recoveryset.OpenVerified(recoveryset.VerifyInput{
		ManifestPath: current, TopologyPath: topologyPath, PublicKey: publicPath,
		KeyID: "operator-v1", IncidentAt: cut.Add(5 * time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	restoreID := uuid.NewString()
	target, err := verifiedSet.PrimaryTarget(media.Service+"/"+media.ID, restoreID, "mp_media")
	if err != nil {
		t.Fatal(err)
	}
	scope := target.Target()
	if scope.ID != restoreID || scope.DatabaseID != media.DatabaseID ||
		scope.TargetDatabase != "mp_media_r_"+strings.ReplaceAll(restoreID, "-", "") {
		t.Fatal("physical primary scope differs from the verified set")
	}
	if err = target.Prepare(t.Context(), "postgres://postgres@pg-media-00-rw.memoryplanet-data.svc.cluster.local:5432/postgres?sslmode=verify-full"); err == nil ||
		!strings.Contains(err.Error(), "isolated primary DNS name") {
		t.Fatal("maintenance connection could use the original namespace", err)
	}

	binding := verifiedSet.MediaBinding()
	activation := wire.ActivationPlan{
		Stamp: wire.Stamp{SnapshotID: binding.SetID, SnapshotEpoch: binding.BarrierEpoch, Epoch: binding.TargetEpoch,
			JournalDigest: manifest.Journal.ReplayDigest},
		Storage: wire.StorageTarget{SourceBucket: binding.SourceBucket, TargetBucket: binding.ReplicaBucket,
			ReplicaID: binding.ReplicaID},
		Layout: &wire.ActivationLayout{SourceEpoch: binding.SourceEpoch, ManifestSHA256: binding.Digest,
			Primaries: map[string]wire.ActivationShard{}},
	}
	for _, d := range manifest.Databases {
		primary := wire.ActivationShard{Owner: d.Shard.Service, Shard: d.Shard.ID, SourceDatabaseID: d.Shard.DatabaseID}
		activation.Layout.Primaries[primary.Key()] = primary
	}
	if err = verifiedSet.AuthorizeActivation(t.Context(), activation, directory); err != nil {
		t.Fatal(err)
	}
	activation.Stamp.JournalDigest = strings.Repeat("b", 64)
	if err = verifiedSet.AuthorizeActivation(t.Context(), activation, directory); err == nil {
		t.Fatal("a different replayed journal allowed activation")
	}
	activation.Stamp.JournalDigest = manifest.Journal.ReplayDigest

	mediaKey := media.Service + "/" + media.ID
	member := activation.Layout.Primaries[mediaKey]
	delete(activation.Layout.Primaries, mediaKey)
	if err = verifiedSet.AuthorizeActivation(t.Context(), activation, directory); err == nil {
		t.Fatal("activation dropped a physical primary from the signed set")
	}
	activation.Layout.Primaries[mediaKey] = member
	infra := filepath.Join(directory, manifest.Fence.Infrastructure.Key)
	old, err := os.ReadFile(infra)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(infra, bytes.Repeat([]byte{0}, len(old)), 0600); err != nil {
		t.Fatal(err)
	}
	if err = verifiedSet.AuthorizeActivation(t.Context(), activation, directory); err == nil {
		t.Fatal("activation accepted replaced source-fencing evidence")
	}
	if err = os.WriteFile(infra, old, 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(valuesPath); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(directory, manifest.Databases[3].CutProof.Key), []byte("damaged"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = command(current); err == nil {
		t.Fatal("recovery values were generated from a corrupted cut")
	}
	if err = os.WriteFile(signedPath, []byte(`{"manifest":{}}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err = run(t.Context(), verify, &output); err == nil {
		t.Fatal("incomplete unsigned set accepted")
	}
}
