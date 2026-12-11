//go:build integration

package events

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	event "memoryplanet/contracts/events"
	wire "memoryplanet/contracts/recovery"
)

func nativeRestorePlan(t *testing.T, label string) wire.BrokerPlan {
	t.Helper()
	root := os.Getenv("MP_FIXTURE_DIR")
	if root == "" {
		t.Skip("isolated native broker required")
	}
	raw, err := os.ReadFile(filepath.Join(root, "bootstrap.json"))
	if err != nil {
		t.Fatal(err)
	}
	var metadata struct {
		Epoch string `json:"recovery_epoch"`
	}
	if json.Unmarshal(raw, &metadata) != nil {
		t.Fatal("invalid fixture metadata")
	}
	seed := uuid.MustParse(metadata.Epoch)
	id := func(role string) string { return uuid.NewSHA1(seed, []byte(label+":"+role)).String() }
	p := wire.BrokerPlan{
		Stamp: wire.Stamp{
			SnapshotID: id("snapshot"), RestoreID: id("restore"), Epoch: id("epoch"),
			SnapshotEpoch: 1, JournalDigest: strings.Repeat("a", 64),
		},
		Checkpoints: map[string]wire.EventCheckpoint{},
	}
	for _, owner := range []string{"identity", "memories", "media", "discovery", "archives"} {
		p.Checkpoints[owner] = wire.EventCheckpoint{
			Algorithm:    "sha256-lines-v1",
			OutboxSHA256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
			InboxSHA256:  "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		}
	}
	return p
}

func nativeRestorePolicy(t *testing.T) StreamPolicy {
	t.Helper()
	p, err := ParseStreamPolicy(os.Getenv("MP_TEST_NATS_STREAM_REPLICAS"), os.Getenv("MP_TEST_NATS_STREAM_MAX_BYTES"))
	if err != nil {
		t.Fatal(err)
	}
	// Preserve replication and all safety rules; small test epochs do not need
	// another production-sized disk reservation in the disposable broker.
	p.MaxBytes = 4 << 20
	return p
}

func restoreMetadata(t *testing.T, p wire.BrokerPlan) map[string]string {
	t.Helper()
	digest, err := p.Digest()
	if err != nil {
		t.Fatal(err)
	}
	return map[string]string{"memoryplanet_restore_id": p.Stamp.RestoreID, "memoryplanet_checkpoint": digest, "memoryplanet_snapshot": p.Stamp.SnapshotID}
}

func TestRestoreBrokerPreparesAllSubscriptions(t *testing.T) {
	p := nativeRestorePlan(t, "complete")
	policy := nativeRestorePolicy(t)
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	_, js := brokerClient(t, os.Getenv("MP_FIXTURE_DIR"), "operator")
	// Deterministic plan identities let the same test recheck the existing R=3
	// groups after one broker stops, rather than creating undersized groups.
	receipt, err := PrepareRestoreBroker(ctx, js, p, policy)
	if err != nil {
		t.Fatal(err)
	}
	if err := receipt.ValidateCurrent(); err != nil {
		t.Fatal(err)
	}
	repeated, err := PrepareRestoreBroker(ctx, js, p, policy)
	if err != nil || repeated != receipt {
		t.Fatal("retry changed recovery identities", repeated, err)
	}
	stream, err := js.Stream(ctx, receipt.Stream)
	if err != nil {
		t.Fatal(err)
	}
	info, err := stream.Info(ctx)
	if err != nil || info.State.Consumers != len(event.ApplicationSubscriptions()) || info.State.LastSeq != 0 || info.State.Msgs != 0 || info.Config.Replicas != policy.Replicas {
		t.Fatal("fresh topology differs", info, err)
	}
	actual := receipt.Consumers.Ordered()
	for i, sub := range event.ApplicationSubscriptions() {
		consumer, err := js.Consumer(ctx, receipt.Stream, sub.Name)
		if err != nil {
			t.Fatal(err)
		}
		state, err := consumer.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if actual[i].Name != sub.Name || actual[i].Subject != sub.Subject(p.Stamp.Epoch) || !actual[i].CreatedAt.Equal(state.Created) ||
			!restoreMetadataMatches(state.Config.Metadata, restoreMetadata(t, p)) {
			t.Fatal("consumer proof does not match server", actual[i], err)
		}
	}
	if err := ConfigureApplication(ctx, js, p.Stamp.Epoch, policy); err != nil {
		t.Fatal("normal startup cannot use restored topology", err)
	}
	again, err := PrepareRestoreBroker(ctx, js, p, policy)
	if err != nil || again != receipt {
		t.Fatal("normal preparation changed restore proof", err)
	}
}

func TestRestoreBrokerRejectsForeignOrUsedTopology(t *testing.T) {
	_ = nativeRestorePlan(t, "preflight")
	policy := nativeRestorePolicy(t)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Second)
	defer cancel()
	_, js := brokerClient(t, os.Getenv("MP_FIXTURE_DIR"), "operator")
	for _, scenario := range []string{"partial", "wrong-filter", "wrong-metadata", "unexpected-consumer", "purged-history"} {
		t.Run(scenario, func(t *testing.T) {
			p := nativeRestorePlan(t, scenario)
			cfg, err := policy.streamConfig(p.Stamp.Epoch)
			if err != nil {
				t.Fatal(err)
			}
			cfg.Metadata = restoreMetadata(t, p)
			stream, err := js.CreateStream(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
				defer stop()
				if err := js.DeleteStream(cleanup, cfg.Name); err != nil {
					t.Error(err)
				}
			})
			if scenario == "purged-history" {
				original := []byte(`{"retained":"prior epoch bytes"}`)
				ack, err := js.Publish(ctx, "mp."+p.Stamp.Epoch+".identity.anchor.v1", original)
				if err != nil {
					t.Fatal(err)
				}
				saved, err := stream.GetMsg(ctx, ack.Sequence)
				if err != nil || !bytes.Equal(saved.Data, original) {
					t.Fatal(err)
				}
				if err := stream.Purge(ctx); err != nil {
					t.Fatal(err)
				}
			} else {
				sub := event.ApplicationSubscriptions()[0]
				filter := sub.Subject(p.Stamp.Epoch)
				metadata := restoreMetadata(t, p)
				if scenario == "wrong-filter" {
					filter = "mp." + p.Stamp.Epoch + ".identity.>"
				}
				if scenario == "wrong-metadata" {
					metadata["memoryplanet_snapshot"] = uuid.NewString()
				}
				first, err := js.CreateConsumer(ctx, cfg.Name, jetstream.ConsumerConfig{
					Durable: sub.Name, FilterSubjects: []string{filter},
					AckPolicy: jetstream.AckExplicitPolicy, AckWait: 30 * time.Second,
					MaxAckPending: 128, MaxRequestBatch: 32, MaxDeliver: -1, MaxWaiting: 512,
					Replicas: policy.Replicas, Metadata: metadata,
				})
				if err != nil {
					t.Fatal(err)
				}
				before, err := first.Info(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if scenario == "unexpected-consumer" {
					if _, err := js.CreateConsumer(ctx, cfg.Name, jetstream.ConsumerConfig{Durable: "foreign", FilterSubjects: []string{"mp." + p.Stamp.Epoch + ".identity.>"}, AckPolicy: jetstream.AckExplicitPolicy}); err != nil {
						t.Fatal(err)
					}
				}
				receipt, err := PrepareRestoreBroker(ctx, js, p, policy)
				after, stateErr := first.Info(ctx)
				if stateErr != nil || !after.Created.Equal(before.Created) || !restoreMetadataMatches(after.Config.Metadata, before.Config.Metadata) || !sameFilters(after.Config, before.Config) {
					t.Fatal("recovery silently rewrote an existing consumer", stateErr)
				}
				if scenario == "partial" {
					if err != nil || !receipt.Consumers.Discovery.CreatedAt.Equal(before.Created) {
						t.Fatal("safe partial preparation did not resume", err)
					}
					return
				}
				if err == nil {
					t.Fatal("conflicting topology was accepted")
				}
				return
			}
			if _, err := PrepareRestoreBroker(ctx, js, p, policy); err == nil {
				t.Fatal("purged prior traffic was treated as a fresh epoch")
			}
		})
	}
}

func sameFilters(a, b jetstream.ConsumerConfig) bool {
	return len(a.FilterSubjects) == 1 && len(b.FilterSubjects) == 1 && a.FilterSubjects[0] == b.FilterSubjects[0] && a.FilterSubject == b.FilterSubject
}
