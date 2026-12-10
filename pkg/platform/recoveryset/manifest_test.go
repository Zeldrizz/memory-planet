package recoveryset

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

func exampleSet() (Manifest, Topology, time.Time) {
	cut := time.Date(2026, time.January, 2, 12, 0, 0, 0, time.UTC)
	m := Manifest{Version: Version, ID: uuid.NewString(), SourceEpoch: uuid.NewString(), TargetEpoch: uuid.NewString(), SourceRegion: "ru-6", TargetRegion: "ru-1", BackupBucket: "example-backups", CutAt: cut, SealedAt: cut.Add(20 * time.Minute)}
	t := Topology{Version: Version, SourceEpoch: m.SourceEpoch, KeyIDs: []string{"journal/identity/v1", "journal/media/v1", "session/v1"}}
	prefix := "recovery/" + m.ID + "/"
	object := func(key string) Object { return Object{Key: prefix + key, SHA256: strings.Repeat("a", 64), Bytes: 128} }
	for _, owner := range []string{"archives", "discovery", "identity", "media", "memories"} {
		shard := Shard{Service: owner, ID: "shard-00", DatabaseID: uuid.NewString()}
		t.Shards = append(t.Shards, shard)
		server := "pg-" + owner + "-00"
		m.Databases = append(m.Databases, Database{Shard: shard, SystemID: "123456789", ServerName: server, DestinationPrefix: "postgres/" + server, BackupID: "20260102T100000", BackupInfo: object("postgres/" + shardKey(shard) + "/backup.info"), BackupStoppedAt: cut.Add(-time.Hour), RestorePoint: "mp_set_" + strings.ReplaceAll(m.ID, "-", ""), TargetLSN: "0/3005680", Timeline: 1, WALThroughLSN: "0/3005750", WALThroughAt: cut.Add(time.Minute)})
	}
	m.Objects = Objects{ReplicaID: uuid.NewString(), SourceBucket: "example-source", ReplicaBucket: "example-hot-replica", Inventory: object("objects/inventory.jsonl"), Count: 2, TotalBytes: 1024, VerifiedAt: cut.Add(time.Minute)}
	m.Keys = Keys{Archive: object("keys/escrow.age"), Format: "age-v1", IDs: append([]string(nil), t.KeyIDs...), VerifiedAt: cut.Add(time.Minute)}
	m.Journal = Journal{LedgerID: uuid.NewString(), Epoch: 1, Cut: object("journal/cut.json"), Manifest: object("journal/manifest.jsonl"), Count: 7, Regions: []string{"ru-1", "ru-6"}, VerifiedAt: cut.Add(time.Minute)}
	m.Fence = Fence{Infrastructure: object("fence/control-plane.json"), WitnessCut: m.Journal.Cut, CompletedAt: cut.Add(3 * time.Minute)}
	return m, t, cut.Add(5 * time.Minute)
}

func TestSignedCompleteSet(t *testing.T) {
	m, topology, incident := exampleSet()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := Seal(m, topology, incident, "backup-operator-v1", private)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := signed.Verify(topology, incident, map[string]ed25519.PublicKey{"backup-operator-v1": public})
	if err != nil || !digestPattern.MatchString(digest) {
		t.Fatal(digest, err)
	}
	raw, err := json.Marshal(signed)
	if err != nil {
		t.Fatal(err)
	}
	var decoded Signed
	if err = Decode(bytes.NewReader(raw), &decoded); err != nil {
		t.Fatal(err)
	}
	if repeated, err := decoded.Verify(topology, incident, map[string]ed25519.PublicKey{"backup-operator-v1": public}); err != nil || repeated != digest {
		t.Fatal("signature did not survive file roundtrip", err)
	}
	signed.Manifest.Objects.TotalBytes++
	if _, err = signed.Verify(topology, incident, map[string]ed25519.PublicKey{"backup-operator-v1": public}); err == nil {
		t.Fatal("changed inventory accepted")
	}
	signed.Manifest = m
	if _, err = signed.Verify(topology, incident, map[string]ed25519.PublicKey{"other": public}); err == nil {
		t.Fatal("unpinned signer accepted")
	}
	wrong, _, _ := ed25519.GenerateKey(rand.Reader)
	if _, err = signed.Verify(topology, incident, map[string]ed25519.PublicKey{"backup-operator-v1": wrong}); err == nil {
		t.Fatal("wrong key accepted")
	}
}

func TestIncompleteOrMixedSetsRefused(t *testing.T) {
	cases := map[string]func(*Manifest, *Topology){
		"missing physical shard": func(m *Manifest, _ *Topology) { m.Databases = m.Databases[:4] },
		"mixed database lineage": func(m *Manifest, _ *Topology) { m.Databases[2].Shard.DatabaseID = uuid.NewString() },
		"same target epoch":      func(m *Manifest, _ *Topology) { m.TargetEpoch = m.SourceEpoch },
		"wrong source epoch":     func(_ *Manifest, p *Topology) { p.SourceEpoch = uuid.NewString() },
		"wrong backup root":      func(m *Manifest, _ *Topology) { m.Databases[0].DestinationPrefix = "postgres/other" },
		"duplicate backup destination": func(m *Manifest, _ *Topology) {
			m.Databases[1].ServerName = m.Databases[0].ServerName
			m.Databases[1].DestinationPrefix = m.Databases[0].DestinationPrefix
		},
		"base newer than cut":              func(m *Manifest, _ *Topology) { m.Databases[0].BackupStoppedAt = m.CutAt.Add(time.Second) },
		"WAL gap":                          func(m *Manifest, _ *Topology) { m.Databases[0].WALThroughLSN = "0/2000000" },
		"invalid LSN":                      func(m *Manifest, _ *Topology) { m.Databases[0].TargetLSN = "0/not-wal" },
		"wrong timeline":                   func(m *Manifest, _ *Topology) { m.Databases[0].Timeline = 0 },
		"wrong restore point":              func(m *Manifest, _ *Topology) { m.Databases[0].RestorePoint = "unrelated" },
		"missing encrypted keys":           func(m *Manifest, _ *Topology) { m.Keys.IDs = m.Keys.IDs[:1] },
		"plaintext key archive":            func(m *Manifest, _ *Topology) { m.Keys.Format = "json" },
		"same region journal copies":       func(m *Manifest, _ *Topology) { m.Journal.Regions = []string{"ru-6", "ru-6"} },
		"unbound witness fence":            func(m *Manifest, _ *Topology) { m.Fence.WitnessCut.SHA256 = strings.Repeat("b", 64) },
		"no infrastructure fence evidence": func(m *Manifest, _ *Topology) { m.Fence.Infrastructure = Object{} },
		"object replica is origin":         func(m *Manifest, _ *Topology) { m.Objects.ReplicaBucket = m.Objects.SourceBucket },
		"missing object bytes":             func(m *Manifest, _ *Topology) { m.Objects.TotalBytes = 0 },
		"foreign set reference":            func(m *Manifest, _ *Topology) { m.Keys.Archive.Key = "recovery/other/keys/key.age" },
		"unsafe object key":                func(m *Manifest, _ *Topology) { m.Keys.Archive.Key += "/../other" },
		"missing evidence digest":          func(m *Manifest, _ *Topology) { m.Objects.Inventory.SHA256 = "" },
		"evidence before cut":              func(m *Manifest, _ *Topology) { m.Objects.VerifiedAt = m.CutAt.Add(-time.Second) },
		"evidence after seal":              func(m *Manifest, _ *Topology) { m.Objects.VerifiedAt = m.SealedAt.Add(time.Second) },
		"unordered topology":               func(_ *Manifest, p *Topology) { p.Shards[0], p.Shards[1] = p.Shards[1], p.Shards[0] },
		"incomplete topology":              func(_ *Manifest, p *Topology) { p.Shards = p.Shards[:4] },
		"duplicate key inventory":          func(_ *Manifest, p *Topology) { p.KeyIDs = []string{"key-a", "key-a"} },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			m, p, at := exampleSet()
			change(&m, &p)
			if m.Validate(p, at) == nil {
				t.Fatal("incomplete or inconsistent recovery set accepted")
			}
		})
	}
	m, p, _ := exampleSet()
	if m.Validate(p, m.CutAt.Add(MaximumLoss)) != nil {
		t.Fatal("exact RPO boundary refused")
	}
	if m.Validate(p, m.CutAt.Add(MaximumLoss+time.Nanosecond)) == nil {
		t.Fatal("over-budget cut accepted")
	}
	if m.Validate(p, m.CutAt.Add(-time.Nanosecond)) == nil {
		t.Fatal("future cut accepted")
	}
}

func TestDecodeAndPrivatePublication(t *testing.T) {
	for _, raw := range []string{`{"version":1,"version":1}`, `{"version":1,"unknown":1}`, `{"version":1} {}`, `{"shards":[{"id":"a","id":"b"}]}`, strings.Repeat("[", 34) + strings.Repeat("]", 34), strings.Repeat(" ", MaxBytes+1)} {
		var value Topology
		if Decode(strings.NewReader(raw), &value) == nil {
			t.Fatal("ambiguous input accepted")
		}
	}
	parent := t.TempDir()
	if err := os.Chmod(parent, 0700); err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(parent, "signed.json")
	var group sync.WaitGroup
	successes := make(chan bool, 8)
	for i := 0; i < 8; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			successes <- Publish(destination, map[string]string{"set": "immutable"}) == nil
		}()
	}
	group.Wait()
	close(successes)
	count := 0
	for ok := range successes {
		if ok {
			count++
		}
	}
	if count != 1 {
		t.Fatal("publication was not exclusive", count)
	}
	before, err := ReadPrivate(destination)
	if err != nil {
		t.Fatal(err)
	}
	if Publish(destination, map[string]string{"set": "changed"}) == nil {
		t.Fatal("existing set overwritten")
	}
	after, err := os.ReadFile(destination)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("existing bytes changed", err)
	}
	link := filepath.Join(parent, "link.json")
	if err = os.Symlink(destination, link); err != nil {
		t.Fatal(err)
	}
	if _, err = ReadPrivate(link); err == nil {
		t.Fatal("symlink input accepted")
	}
	if err = os.Chmod(destination, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err = ReadPrivate(destination); err == nil {
		t.Fatal("shared private file accepted")
	}
}

func TestActualEvidenceFiles(t *testing.T) {
	m, _, _ := exampleSet()
	directory := t.TempDir()
	if err := os.Chmod(directory, 0700); err != nil {
		t.Fatal(err)
	}
	values, err := m.Evidence()
	if err != nil {
		t.Fatal(err)
	}
	// The manifest deliberately contains placeholder digests: real bytes must
	// reject them even when its structure and a trusted signature are valid.
	for _, value := range values {
		path := filepath.Join(directory, value.Key)
		if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path, bytes.Repeat([]byte("x"), int(value.Bytes)), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = VerifyEvidence(t.Context(), m, directory); err == nil {
		t.Fatal("claimed digests accepted without matching bytes")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = VerifyEvidence(ctx, m, directory); err != context.Canceled {
		t.Fatal("cancelled verification continued", err)
	}
	outside := filepath.Join(t.TempDir(), "foreign")
	if err = os.WriteFile(outside, []byte("private"), 0600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, values[0].Key)
	if err = os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(outside, path); err != nil {
		t.Fatal(err)
	}
	if _, err = VerifyEvidence(t.Context(), m, directory); err == nil {
		t.Fatal("outside symlink accepted")
	}
}
