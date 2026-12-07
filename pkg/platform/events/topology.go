package events

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"

	wire "memoryplanet/contracts/events"
)

func StreamName(epoch string) string { return "MP_DOMAIN_" + strings.ReplaceAll(epoch, "-", "_") }

// ConfigureStream is an operator operation. Runtime broker identities do not
// have permission to create, update or delete streams or consumers.
func ConfigureStream(ctx context.Context, js jetstream.JetStream, epoch string) (jetstream.Stream, error) {
	parsed, err := uuid.Parse(epoch)
	if err != nil || parsed == uuid.Nil || parsed.String() != epoch {
		return nil, errors.New("invalid recovery epoch")
	}
	return js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name: StreamName(epoch), Subjects: []string{"mp." + epoch + ".>"}, Retention: jetstream.LimitsPolicy,
		Storage: jetstream.FileStorage, Replicas: 1, MaxBytes: 512 << 20, MaxAge: 7 * 24 * time.Hour,
		MaxMsgSize: wire.MaxBytes, Discard: jetstream.DiscardNew, Duplicates: 2 * time.Minute,
	})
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
