package events

import (
	"context"
	"errors"
	"reflect"
	"regexp"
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
	parsed, err := uuid.Parse(epoch)
	if err != nil || parsed == uuid.Nil || parsed.String() != epoch {
		return nil, errors.New("consumer requires a canonical recovery epoch")
	}
	if len(subjects) == 0 || !consumerName.MatchString(name) {
		return nil, errors.New("consumer requires name and explicit subjects")
	}
	for _, subject := range subjects {
		if !strings.HasPrefix(subject, "mp."+epoch+".") {
			return nil, errors.New("consumer subject belongs to another epoch")
		}
	}
	stream, err := js.Stream(ctx, StreamName(epoch))
	if err != nil {
		return nil, err
	}
	streamInfo, err := stream.Info(ctx)
	if err != nil {
		return nil, err
	}
	if streamInfo.Config.Replicas != 1 && streamInfo.Config.Replicas != 3 {
		return nil, errors.New("consumer requires an explicitly replicated stream")
	}
	expected := jetstream.ConsumerConfig{
		Durable: name, FilterSubjects: append([]string(nil), subjects...), AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: 30 * time.Second, MaxAckPending: 128, MaxRequestBatch: 32, MaxDeliver: -1, MaxWaiting: 512,
		Replicas: streamInfo.Config.Replicas,
	}
	consumer, err := js.Consumer(ctx, StreamName(epoch), name)
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		consumer, err = js.CreateConsumer(ctx, StreamName(epoch), expected)
	}
	if err != nil {
		return nil, err
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		return nil, err
	}
	if !compatibleConsumerPolicy(info.Config, expected) {
		return nil, errors.New("existing consumer differs from deployment policy; explicit reconfiguration is required")
	}
	return consumer, nil
}

var consumerName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$`)

// A normal preparation never mutates a durable subscription or its ACK floor.
// Zero replicas means inheriting the stream replication policy on NATS servers.
func compatibleConsumerPolicy(actual, expected jetstream.ConsumerConfig) bool {
	return actual.Durable == expected.Durable &&
		reflect.DeepEqual(actual.FilterSubjects, expected.FilterSubjects) && actual.FilterSubject == "" &&
		actual.AckPolicy == expected.AckPolicy && actual.AckWait == expected.AckWait &&
		actual.MaxAckPending == expected.MaxAckPending && actual.MaxRequestBatch == expected.MaxRequestBatch &&
		actual.MaxDeliver == expected.MaxDeliver && actual.MaxWaiting == expected.MaxWaiting &&
		(actual.Replicas == 0 || actual.Replicas == expected.Replicas) && !actual.MemoryStorage &&
		actual.DeliverPolicy == jetstream.DeliverAllPolicy && actual.OptStartSeq == 0 && actual.OptStartTime == nil &&
		actual.DeliverSubject == "" && actual.DeliverGroup == "" &&
		actual.ReplayPolicy == jetstream.ReplayInstantPolicy && len(actual.BackOff) == 0 &&
		actual.InactiveThreshold == 0 && actual.PauseUntil == nil && !actual.HeadersOnly &&
		actual.RateLimit == 0 && actual.MaxRequestExpires == 0 && actual.MaxRequestMaxBytes == 0 &&
		actual.PriorityPolicy == jetstream.PriorityPolicyNone && actual.PinnedTTL == 0 && len(actual.PriorityGroups) == 0
}

const MemoriesMediaConsumerName = "memories-media-events-v1"
const MediaLifecycleConsumerName = "media-lifecycle-v1"

// ConfigureApplication prepares every deployed subscription with an operator
// identity. It preserves existing events and delivery positions on every retry.
func ConfigureApplication(ctx context.Context, js jetstream.JetStream, epoch string, policy StreamPolicy) error {
	if _, err := ConfigureStream(ctx, js, epoch, policy); err != nil {
		return err
	}
	for _, consumer := range []struct{ name, event string }{
		{DiscoveryConsumerName, "memories.owner.changed.v1"},
		{MemoriesMediaConsumerName, "media.asset.ready.v1"},
		{MediaLifecycleConsumerName, "memories.attachment.bound.v1"},
	} {
		if _, err := ConfigureConsumer(ctx, js, epoch, consumer.name, []string{"mp." + epoch + "." + consumer.event}); err != nil {
			return err
		}
	}
	return nil
}
