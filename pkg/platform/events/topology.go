package events

import (
	"context"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"

	wire "memoryplanet/contracts/events"
)

func StreamName(epoch string) string { return "MP_DOMAIN_" + strings.ReplaceAll(epoch, "-", "_") }

// StreamPolicy is the durable deployment capacity, not a per-process default.
// MaxBytes bounds logical stream bytes; JetStream stores one copy per replica.
type StreamPolicy struct {
	Replicas int
	MaxBytes int64
}

// ParseStreamPolicy requires an explicit policy for operator commands. Missing
// settings must never downgrade a production stream to a single replica.
func ParseStreamPolicy(replicas, maxBytes string) (StreamPolicy, error) {
	r, err := strconv.Atoi(replicas)
	if err != nil {
		return StreamPolicy{}, errors.New("NATS stream replica count is required")
	}
	bytes, err := strconv.ParseInt(maxBytes, 10, 64)
	if err != nil {
		return StreamPolicy{}, errors.New("NATS stream capacity in bytes is required")
	}
	p := StreamPolicy{Replicas: r, MaxBytes: bytes}
	if err := p.validate(); err != nil {
		return StreamPolicy{}, err
	}
	return p, nil
}

func (p StreamPolicy) validate() error {
	if p.Replicas != 1 && p.Replicas != 3 {
		return errors.New("NATS stream requires one development or three production replicas")
	}
	if p.MaxBytes < wire.MaxBytes {
		return errors.New("NATS stream capacity is smaller than one maximum event")
	}
	return nil
}

func (p StreamPolicy) streamConfig(epoch string) (jetstream.StreamConfig, error) {
	if err := p.validate(); err != nil {
		return jetstream.StreamConfig{}, err
	}
	parsed, err := uuid.Parse(epoch)
	if err != nil || parsed == uuid.Nil || parsed.String() != epoch {
		return jetstream.StreamConfig{}, errors.New("invalid recovery epoch")
	}
	return jetstream.StreamConfig{
		Name: StreamName(epoch), Subjects: []string{"mp." + epoch + ".>"},
		Retention: jetstream.LimitsPolicy, Storage: jetstream.FileStorage,
		Replicas: p.Replicas, MaxBytes: p.MaxBytes, MaxAge: 7 * 24 * time.Hour,
		MaxMsgSize: wire.MaxBytes, Discard: jetstream.DiscardNew,
		Duplicates: 2 * time.Minute,
	}, nil
}

// ConfigureStream is an idempotent operator operation. Existing history is not
// mutated to satisfy changed capacity settings; that requires a planned broker
// reconfiguration. Runtime identities have no topology mutation permissions.
func ConfigureStream(ctx context.Context, js jetstream.JetStream, epoch string, policy StreamPolicy) (jetstream.Stream, error) {
	cfg, err := policy.streamConfig(epoch)
	if err != nil {
		return nil, err
	}
	stream, err := js.Stream(ctx, cfg.Name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return js.CreateStream(ctx, cfg)
	}
	if err != nil {
		return nil, err
	}
	info, err := stream.Info(ctx)
	if err != nil {
		return nil, err
	}
	if !compatibleStreamPolicy(info.Config, cfg) {
		return nil, errors.New("existing stream differs from deployment policy; explicit reconfiguration is required")
	}
	return stream, nil
}

func compatibleStreamPolicy(actual, expected jetstream.StreamConfig) bool {
	return reflect.DeepEqual(actual.Subjects, expected.Subjects) &&
		actual.Storage == expected.Storage && actual.Retention == expected.Retention &&
		actual.Replicas == expected.Replicas && actual.MaxBytes == expected.MaxBytes &&
		actual.MaxAge == expected.MaxAge && actual.MaxMsgSize == expected.MaxMsgSize &&
		actual.Discard == expected.Discard && actual.Duplicates == expected.Duplicates &&
		!actual.NoAck && !actual.Sealed && actual.Mirror == nil && len(actual.Sources) == 0 &&
		actual.SubjectTransform == nil && actual.RePublish == nil &&
		actual.MaxMsgs == -1 && actual.MaxMsgsPerSubject == -1
}

func ConfigureConsumer(
	ctx context.Context,
	js jetstream.JetStream,
	epoch, name string,
	subjects []string,
) (jetstream.Consumer, error) {
	if len(subjects) == 0 || name == "" {
		return nil, errors.New("consumer requires name and explicit subjects")
	}
	for _, subject := range subjects {
		if !strings.HasPrefix(subject, "mp."+epoch+".") {
			return nil, errors.New("consumer subject belongs to another epoch")
		}
	}
	return js.CreateOrUpdateConsumer(ctx, StreamName(epoch), jetstream.ConsumerConfig{
		Durable: name, FilterSubjects: subjects, AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: 30 * time.Second, MaxAckPending: 128, MaxRequestBatch: 32, MaxDeliver: -1,
	})
}
