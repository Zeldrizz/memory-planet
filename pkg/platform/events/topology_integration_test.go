//go:build integration

package events

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
)

func TestBrokerConfiguredDurability(t *testing.T) {
	directory := os.Getenv("MP_FIXTURE_DIR")
	if directory == "" {
		t.Skip("MP_FIXTURE_DIR required for an isolated broker fixture")
	}
	policy, err := ParseStreamPolicy(os.Getenv("MP_TEST_NATS_STREAM_REPLICAS"), os.Getenv("MP_TEST_NATS_STREAM_MAX_BYTES"))
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(directory, "bootstrap.json"))
	if err != nil {
		t.Fatal("fixture metadata unavailable")
	}
	var metadata struct {
		Epoch string `json:"recovery_epoch"`
	}
	if err = json.Unmarshal(data, &metadata); err != nil {
		t.Fatal("invalid fixture metadata")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, js := brokerClient(t, directory, "operator")
	stream, err := ConfigureStream(ctx, js, metadata.Epoch, policy)
	if err != nil {
		t.Fatal(err)
	}
	before, err := stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Repeated provisioning is safe even when the stream already has history.
	if _, err = ConfigureStream(ctx, js, metadata.Epoch, policy); err != nil {
		t.Fatal(err)
	}
	wrong := policy
	if wrong.Replicas == 3 {
		wrong.Replicas = 1
	} else {
		wrong.Replicas = 3
	}
	if _, err = ConfigureStream(ctx, js, metadata.Epoch, wrong); err == nil || !strings.Contains(err.Error(), "existing stream differs") {
		t.Fatalf("mismatched policy was not rejected before mutation: %v", err)
	}
	after, err := stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if after.Config.Replicas != policy.Replicas || after.Config.MaxBytes != policy.MaxBytes || after.State.LastSeq != before.State.LastSeq {
		t.Fatal("operator retry or mismatched policy changed stream durability/history")
	}
	if before.State.LastSeq > 0 {
		if _, err = stream.GetMsg(ctx, before.State.LastSeq); err != nil {
			t.Fatal("previously committed event is unavailable", err)
		}
	}
	payload := []byte(`{"probe":"durable-broker"}`)
	ack, err := js.Publish(ctx, "mp."+metadata.Epoch+".identity.broker.check.v1", payload, jetstream.WithMsgID(uuid.NewString()))
	if err != nil {
		t.Fatal("quorum did not acknowledge a new event", err)
	}
	message, err := stream.GetMsg(ctx, ack.Sequence)
	if err != nil || !bytes.Equal(message.Data, payload) {
		t.Fatal("acknowledged event cannot be read back", err)
	}
	t.Logf("durable stream: replicas=%d, capacity=%d, previous_sequence=%d, committed_sequence=%d", policy.Replicas, policy.MaxBytes, before.State.LastSeq, ack.Sequence)
}

func TestConsumerPreparationPreservesAcknowledgedDeliveryProgress(t *testing.T) {
	directory := os.Getenv("MP_FIXTURE_DIR")
	if directory == "" {
		t.Skip("MP_FIXTURE_DIR required for isolated broker")
	}
	raw, err := os.ReadFile(filepath.Join(directory, "bootstrap.json"))
	if err != nil {
		t.Fatal(err)
	}
	var metadata struct {
		Epoch string `json:"recovery_epoch"`
	}
	if err := json.Unmarshal(raw, &metadata); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	_, js := brokerClient(t, directory, "operator")
	name := "prepare_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	subject := "mp." + metadata.Epoch + ".identity.prepare." + name
	subjects := []string{subject}
	consumer, err := ConfigureConsumer(ctx, js, metadata.Epoch, name, subjects)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if err := js.DeleteConsumer(cleanup, StreamName(metadata.Epoch), name); err != nil {
			t.Error(err)
		}
	})
	ack, err := js.Publish(ctx, subject, []byte(`{"probe":"consumer-preparation"}`))
	if err != nil {
		t.Fatal(err)
	}
	batch, err := consumer.Fetch(1, jetstream.FetchMaxWait(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	received := false
	for message := range batch.Messages() {
		if err := message.DoubleAck(ctx); err != nil {
			t.Fatal(err)
		}
		received = true
	}
	if !received || batch.Error() != nil {
		t.Fatal("new consumer did not acknowledge a message", batch.Error())
	}
	before, err := consumer.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if before.AckFloor.Stream != ack.Sequence {
		t.Fatal("ACK did not establish expected delivery position", before.AckFloor, ack)
	}
	if _, err := ConfigureConsumer(ctx, js, metadata.Epoch, name, subjects); err != nil {
		t.Fatal(err)
	}
	if _, err := ConfigureConsumer(ctx, js, metadata.Epoch, name, []string{"mp." + metadata.Epoch + ".identity.other"}); err == nil {
		t.Fatal("changed filter silently reconfigured subscription")
	}
	after, err := consumer.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !before.Created.Equal(after.Created) || before.Delivered.Stream != after.Delivered.Stream || before.Delivered.Consumer != after.Delivered.Consumer || before.AckFloor.Stream != after.AckFloor.Stream || before.AckFloor.Consumer != after.AckFloor.Consumer || !reflect.DeepEqual(before.Config.FilterSubjects, after.Config.FilterSubjects) {
		t.Fatal("preparation changed consumer history or filters", before, after)
	}
	stream, err := js.Stream(ctx, StreamName(metadata.Epoch))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.GetMsg(ctx, ack.Sequence); err != nil {
		t.Fatal("preparation discarded acknowledged event", err)
	}
}
