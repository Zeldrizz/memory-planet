package recoveryset

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"memoryplanet/contracts/privacy"
)

func TestVerifiedPointChecksActualDatabaseEvidence(t *testing.T) {
	m, topology, incident := exampleSet()
	m.Version, m.BarrierEpoch = VerifiedPointVersion, 3
	m.Objects.Count, m.Objects.TotalBytes = 0, 0
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	write := func(key string, data []byte) Object {
		t.Helper()
		path := filepath.Join(root, key)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256(data)
		return Object{Key: key, Bytes: uint64(len(data)), SHA256: hex.EncodeToString(digest[:])}
	}
	object := func(o Object) Object { return write(o.Key, []byte("fixture evidence")) }
	m.Keys.Archive = object(m.Keys.Archive)
	m.Fence.Infrastructure = object(m.Fence.Infrastructure)
	m.Journal.Cut = object(m.Journal.Cut)
	m.Fence.WitnessCut = m.Journal.Cut
	digest := sha256.Sum256(nil)
	m.Journal.ReplayDigest, m.Journal.Count = hex.EncodeToString(digest[:]), 0
	page, err := json.Marshal(privacy.ManifestPage{
		SnapshotID: uuid.NewString(), Digest: m.Journal.ReplayDigest, Items: []privacy.ManifestReceipt{},
	})
	if err != nil {
		t.Fatal(err)
	}
	m.Journal.Manifest = write(m.Journal.Manifest.Key, append(page, '\n'))
	media := m.Databases[3].Shard
	var inventory bytes.Buffer
	encoder := json.NewEncoder(&inventory)
	if err := encoder.Encode(InventoryRecord{Kind: "header", Header: &MediaHeader{
		SetID: m.ID, SourceEpoch: m.SourceEpoch, ReplicaID: m.Objects.ReplicaID,
		ShardID: media.ID, DatabaseID: media.DatabaseID, Source: m.Objects.SourceBucket, Replica: m.Objects.ReplicaBucket,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := encoder.Encode(InventoryRecord{Kind: "end", Totals: &MediaTotals{}}); err != nil {
		t.Fatal(err)
	}
	m.Objects.Inventory = write(m.Objects.Inventory.Key, inventory.Bytes())
	points := make([]DatabasePoint, len(m.Databases))
	writePoint := func(point DatabasePoint) *Object {
		t.Helper()
		encoded, err := json.Marshal(point)
		if err != nil {
			t.Fatal(err)
		}
		proof := write("recovery/"+m.ID+"/postgres/"+shardKey(point.Scope.Shard)+"/point.json", encoded)
		return &proof
	}
	for i := range m.Databases {
		d := &m.Databases[i]
		d.BackupInfo = object(d.BackupInfo)
		points[i] = DatabasePoint{
			Scope:    CutScope{Shard: d.Shard, SourceEpoch: m.SourceEpoch, SetID: m.ID, BarrierEpoch: m.BarrierEpoch},
			FrozenAt: m.CutAt, MarkedAt: m.CutAt.Add(time.Second), SystemID: d.SystemID,
			Name: d.RestorePoint, LSN: d.TargetLSN, Segment: "000000010000000000000003", Timeline: d.Timeline,
		}
		d.CutProof = writePoint(points[i])
	}
	if err := m.Validate(topology, incident); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyEvidence(t.Context(), m, root); err != nil {
		t.Fatal(err)
	}
	m.Journal.Count = 1
	if _, err := VerifyEvidence(t.Context(), m, root); err == nil {
		t.Fatal("signed count differed from the journal stream")
	}
	m.Journal.Count = 0
	point := points[0]
	point.LSN = "0/3005681"
	m.Databases[0].CutProof = writePoint(point)
	if _, err := VerifyEvidence(t.Context(), m, root); err == nil {
		t.Fatal("proof with a different LSN accepted despite its valid file hash")
	}
	m.Databases[0].CutProof = nil
	if err := m.Validate(topology, incident); err == nil {
		t.Fatal("missing point accepted in current manifest")
	}
	m.Databases[0].CutProof = writePoint(points[0])
	m.CutAt = m.CutAt.Add(-time.Second)
	if _, err := VerifyEvidence(t.Context(), m, root); err == nil {
		t.Fatal("cut timestamp differs from verified barrier records")
	}
}
