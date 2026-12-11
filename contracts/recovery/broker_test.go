package recovery

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	events "memoryplanet/contracts/events"
)

func historicalActivation(t *testing.T) ActivationPlan {
	t.Helper()
	stamp := Stamp{
		SnapshotID: "00000000-0000-0000-0000-000000000001", SnapshotEpoch: 1,
		RestoreID: "00000000-0000-0000-0000-000000000002",
		Epoch:     "00000000-0000-0000-0000-000000000003", JournalDigest: strings.Repeat("a", 64),
	}
	a, _ := NewAccountBuilder(stamp)
	g, _ := NewAttachmentGraph(stamp)
	e, _ := NewEconomyBuilder(stamp)
	p, _ := NewProjectionBuilder(stamp)
	plan := ActivationPlan{
		Stamp: stamp, Accounts: a.Seal(), Attachments: g.Seal(),
		Economy: e.Seal(), Projection: p.Seal(),
		Events: BrokerPlan{Stamp: stamp, Checkpoints: map[string]EventCheckpoint{}},
	}
	for _, owner := range []string{"identity", "memories", "media", "discovery", "archives"} {
		plan.Events.Checkpoints[owner] = EventCheckpoint{
			Algorithm:    "sha256-lines-v1",
			OutboxSHA256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
			InboxSHA256:  "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		}
	}
	digest, err := plan.Events.Digest()
	if err != nil {
		t.Fatal(err)
	}
	plan.Storage = StorageTarget{RestoreID: stamp.RestoreID, SourceBucket: "source", TargetBucket: "target"}
	plan.Archives = ArchiveGraph{Stamp: stamp, SHA256: plan.Economy.SHA256}
	plan.Broker = BrokerReceipt{
		Stamp: stamp, CheckpointsSHA256: digest,
		Stream: "MP_DOMAIN_00000000_0000_0000_0000_000000000003", Consumer: events.DiscoveryConsumerName,
		StreamCreatedAt:   time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		ConsumerCreatedAt: time.Date(2026, 1, 1, 0, 0, 1, 0, time.UTC),
	}
	return plan
}

func completeBroker(plan ActivationPlan) ActivationPlan {
	set := BrokerConsumerSet{}
	for _, s := range events.ApplicationSubscriptions() {
		c := BrokerConsumer{Name: s.Name, Subject: s.Subject(plan.Stamp.Epoch), CreatedAt: plan.Broker.ConsumerCreatedAt}
		switch s.Owner {
		case "discovery":
			set.Discovery = c
		case "memories":
			set.Memories = c
		case "media":
			set.Media = c
		}
	}
	plan.Broker.Consumers = set
	return plan
}

func TestHistoricalActivationDigestRemainsByteStable(t *testing.T) {
	plan := historicalActivation(t)
	digest, err := plan.Digest()
	// Captured from the preceding source format before adding Consumers.
	if err != nil || digest != "17118a5535722452194a1849e004d07c1504324ef2becf363a23e75fb5feee99" {
		t.Fatal("historical activation hash changed", digest, err)
	}
	raw, err := json.Marshal(plan.Broker)
	if err != nil || bytes.Contains(raw, []byte(`"consumers"`)) {
		t.Fatal("empty extension changed old wire bytes", string(raw), err)
	}
	var decoded BrokerReceipt
	if err := json.Unmarshal(raw, &decoded); err != nil || decoded != plan.Broker {
		t.Fatal("historical receipt does not round trip", err)
	}
	if err := plan.Broker.ValidateCurrent(); err == nil {
		t.Fatal("legacy hashable receipt admitted new activation")
	}
}

func TestCurrentActivationBindsEveryApplicationSubscription(t *testing.T) {
	plan := completeBroker(historicalActivation(t))
	initial, err := plan.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if err := plan.Broker.ValidateCurrent(); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*BrokerReceipt){
		"missing-memories":       func(b *BrokerReceipt) { b.Consumers.Memories = BrokerConsumer{} },
		"missing-media":          func(b *BrokerReceipt) { b.Consumers.Media = BrokerConsumer{} },
		"wrong-subject":          func(b *BrokerReceipt) { b.Consumers.Media.Subject = "mp.foreign.memories.attachment.bound.v1" },
		"wrong-identity":         func(b *BrokerReceipt) { b.Consumers.Media.Name = events.MemoriesMediaConsumerName },
		"ambiguous-discovery":    func(b *BrokerReceipt) { b.Consumers.Discovery.CreatedAt = b.ConsumerCreatedAt.Add(time.Second) },
		"missing-stream-birth":   func(b *BrokerReceipt) { b.StreamCreatedAt = time.Time{} },
		"missing-consumer-birth": func(b *BrokerReceipt) { b.Consumers.Media.CreatedAt = time.Time{} },
	} {
		t.Run(name, func(t *testing.T) {
			changed := plan
			change(&changed.Broker)
			if _, err := changed.Digest(); err == nil {
				t.Fatal("partial or substituted topology accepted")
			}
		})
	}
	changed := plan
	changed.Broker.Consumers.Media.CreatedAt = changed.Broker.Consumers.Media.CreatedAt.Add(time.Second)
	if digest, err := changed.Digest(); err != nil || digest == initial {
		t.Fatal("consumer identity not bound to plan hash", digest, err)
	}
	// Creation clocks may differ across Raft leaders; identity/metadata checks
	// must not assume wall-clock ordering between independent server nodes.
	skewed := plan
	skewed.Broker.Consumers.Media.CreatedAt = skewed.Broker.StreamCreatedAt.Add(-time.Second)
	if err := skewed.Broker.ValidateCurrent(); err != nil {
		t.Fatal("clock skew rejected otherwise complete receipt", err)
	}
}
