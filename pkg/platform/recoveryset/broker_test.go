package recoveryset

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/recovery"
)

func TestAuthorizeBrokerBindsSignedPrimariesAndFence(t *testing.T) {
	m, _, _ := exampleSet()
	m.Version, m.BarrierEpoch = VerifiedPointVersion, 1
	m.Journal.ReplayDigest = strings.Repeat("a", 64)
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	write := func(name string) Object {
		t.Helper()
		value := []byte("fixture " + name)
		if err := os.WriteFile(filepath.Join(dir, name), value, 0600); err != nil {
			t.Fatal(err)
		}
		return Object{Key: name, SHA256: fmt.Sprintf("%x", sha256.Sum256(value)), Bytes: uint64(len(value))}
	}
	m.Fence.Infrastructure, m.Fence.WitnessCut = write("fence.json"), write("witness.json")
	v := Verified{manifest: m, digest: strings.Repeat("a", 64)}
	plan := wire.BrokerPlan{
		Sharded: true,
		Stamp: wire.Stamp{
			SnapshotID: m.ID, RestoreID: uuid.NewString(), Epoch: m.TargetEpoch,
			SnapshotEpoch: m.BarrierEpoch, JournalDigest: m.Journal.ReplayDigest,
		},
		Checkpoints: make(map[string]wire.EventCheckpoint, len(m.Databases)),
	}
	for _, primary := range m.Databases {
		plan.Checkpoints[shardKey(primary.Shard)] = wire.EventCheckpoint{
			Algorithm: "sha256-lines-v1", OutboxSHA256: strings.Repeat("b", 64), InboxSHA256: strings.Repeat("c", 64),
		}
	}
	endpoint, err := v.AuthorizeBroker(t.Context(), plan, dir)
	if want := "tls://nats.mp-restore-" + strings.ReplaceAll(m.ID, "-", "") + ".svc.cluster.local:4222"; err != nil || endpoint != want {
		t.Fatalf("expected %s, got %s and %v", want, endpoint, err)
	}
	reject := func(plan wire.BrokerPlan) {
		t.Helper()
		result, err := v.AuthorizeBroker(t.Context(), plan, dir)
		if err == nil || result != "" {
			t.Fatal("invalid broker plan produced a target endpoint", result, err)
		}
	}
	wrongEpoch := plan
	wrongEpoch.Stamp.Epoch = m.SourceEpoch
	reject(wrongEpoch)
	wrongJournal := plan
	wrongJournal.Stamp.JournalDigest = strings.Repeat("d", 64)
	reject(wrongJournal)

	key := shardKey(m.Databases[0].Shard)
	checkpoint := plan.Checkpoints[key]
	foreign := m.Databases[0].Shard.Service + "/other-shard"
	delete(plan.Checkpoints, key)
	plan.Checkpoints[foreign] = checkpoint
	reject(plan)
	delete(plan.Checkpoints, foreign)
	plan.Checkpoints[key] = checkpoint

	if err := os.WriteFile(filepath.Join(dir, "witness.json"), []byte("changed"), 0600); err != nil {
		t.Fatal(err)
	}
	reject(plan)
}
