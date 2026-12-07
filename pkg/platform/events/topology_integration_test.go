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
