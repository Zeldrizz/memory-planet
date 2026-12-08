package events

import (
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go/jetstream"
	wire "memoryplanet/contracts/events"
)

type unavailableDeliveryStore struct{ rejectionError error }

func (unavailableDeliveryStore) Ready(context.Context, string) error { return nil }
func (unavailableDeliveryStore) Apply(context.Context, string, wire.Envelope, Effect) error {
	return errors.New("unexpected domain access")
}
func (unavailableDeliveryStore) Quarantine(context.Context, wire.Envelope, int, string) error {
	return errors.New("unexpected quarantine access")
}
func (s unavailableDeliveryStore) Reject(context.Context, string, []byte, string) error {
	return s.rejectionError
}

type invalidDelivery struct {
	jetstream.Msg
	acknowledgements int
}

func (*invalidDelivery) Metadata() (*jetstream.MsgMetadata, error) {
	return &jetstream.MsgMetadata{NumDelivered: 1}, nil
}
func (*invalidDelivery) Subject() string                   { return "mp.invalid" }
func (*invalidDelivery) Data() []byte                      { return []byte(`{"owner_id":"untrusted"}`) }
func (m *invalidDelivery) DoubleAck(context.Context) error { m.acknowledgements++; return nil }

func TestInvalidConsumerConfigurationDoesNotInspectMessage(t *testing.T) {
	for _, consumer := range []Consumer{
		{Store: unavailableDeliveryStore{}, Epoch: uuid.NewString()},
		{Store: unavailableDeliveryStore{}, Epoch: "", Effect: func(context.Context, pgx.Tx, wire.Envelope) error { return nil }},
	} {
		if err := consumer.Process(context.Background(), nil); err == nil {
			t.Fatal("invalid consumer configuration accepted")
		}
	}
}

func TestFailedEvidencePersistenceDoesNotAcknowledgeInvalidMessage(t *testing.T) {
	failure := errors.New("diagnostic primary unavailable")
	consumer := Consumer{Store: unavailableDeliveryStore{rejectionError: failure}, Epoch: uuid.NewString(), Effect: func(context.Context, pgx.Tx, wire.Envelope) error { return nil }}
	message := &invalidDelivery{}
	if err := consumer.Process(context.Background(), message); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if message.acknowledgements != 0 {
		t.Fatal("invalid message acknowledged without durable evidence")
	}
	consumer.Store = unavailableDeliveryStore{}
	if err := consumer.Process(context.Background(), message); err != nil || message.acknowledgements != 1 {
		t.Fatal("durably retained invalid message not acknowledged", err)
	}
}

func TestRejectionHashUsesOriginalBytesAndBoundedMetadata(t *testing.T) {
	subject, body := "mp.current.memories.owner.changed.v1", []byte(`{ "bad":true }`)
	value, err := rejection(subject, body, "invalid_envelope")
	if err != nil {
		t.Fatal(err)
	}
	expected := sha256.Sum256(append(append([]byte(subject), 0), body...))
	if value.digest != expected || string(value.body) != string(body) {
		t.Fatal("evidence bytes changed")
	}
	for _, test := range []struct {
		subject string
		body    []byte
		reason  string
	}{
		{strings.Repeat("x", 1025), body, "invalid_envelope"},
		{subject, make([]byte, wire.MaxBytes+1), "invalid_envelope"},
		{subject, body, "unbounded raw exception text"},
	} {
		if _, err := rejection(test.subject, test.body, test.reason); err == nil {
			t.Fatal("invalid rejection bounds accepted")
		}
	}
}
