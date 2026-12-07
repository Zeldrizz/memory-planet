package events

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go/jetstream"

	envelope "memoryplanet/contracts/events"
	wire "memoryplanet/contracts/recovery"
)

const DiscoveryConsumerName = "discovery-projector-v1"

// PrepareRestoreBroker exclusively uses a fresh epoch namespace. It refuses an
// existing stream with any delivered/purged history and never updates it into
// compliance. The prior stream remains untouched for operator diagnosis.
func PrepareRestoreBroker(
	ctx context.Context,
	js jetstream.JetStream,
	p wire.BrokerPlan,
) (wire.BrokerReceipt, error) {
	out := wire.BrokerReceipt{
		Stamp:    p.Stamp,
		Stream:   StreamName(p.Stamp.Epoch),
		Consumer: DiscoveryConsumerName,
	}
	digest, err := p.Digest()
	if err != nil {
		return out, err
	}
	out.CheckpointsSHA256 = digest
	metadata := map[string]string{
		"memoryplanet_restore_id": p.Stamp.RestoreID,
		"memoryplanet_checkpoint": digest,
		"memoryplanet_snapshot":   p.Stamp.SnapshotID,
	}
	cfg := jetstream.StreamConfig{
		Name:       out.Stream,
		Subjects:   []string{"mp." + p.Stamp.Epoch + ".>"},
		Retention:  jetstream.LimitsPolicy,
		Storage:    jetstream.FileStorage,
		Replicas:   1,
		MaxBytes:   512 << 20,
		MaxAge:     7 * 24 * time.Hour,
		MaxMsgSize: envelope.MaxBytes,
		Discard:    jetstream.DiscardNew,
		Duplicates: 2 * time.Minute,
		Metadata:   metadata,
	}
	stream, err := js.Stream(ctx, out.Stream)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		stream, err = js.CreateStream(ctx, cfg)
	}
	if err != nil {
		return out, fmt.Errorf("restore broker stream unavailable: %w", err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		return out, err
	}
	got := info.Config
	if !reflect.DeepEqual(got.Subjects, cfg.Subjects) || !restoreMetadataMatches(got.Metadata, metadata) ||
		got.Storage != cfg.Storage ||
		got.Retention != cfg.Retention ||
		got.Replicas != cfg.Replicas ||
		got.MaxBytes != cfg.MaxBytes ||
		got.MaxAge != cfg.MaxAge ||
		got.MaxMsgSize != cfg.MaxMsgSize ||
		got.Discard != cfg.Discard ||
		got.Duplicates != cfg.Duplicates ||
		got.MaxMsgs != -1 || got.MaxMsgsPerSubject != -1 || got.MaxConsumers != -1 ||
		got.NoAck || got.DiscardNewPerSubject || got.FirstSeq != 0 || got.AllowRollup ||
		got.AllowMsgTTL || got.SubjectDeleteMarkerTTL != 0 || got.AllowMsgCounter ||
		got.AllowAtomicPublish || got.AllowMsgSchedules || got.AllowBatchPublish ||
		got.DenyDelete || got.DenyPurge || got.Template != "" ||
		got.ConsumerLimits.InactiveThreshold != 0 || got.ConsumerLimits.MaxAckPending != 0 ||
		got.Sealed ||
		got.Mirror != nil ||
		len(got.Sources) != 0 ||
		got.SubjectTransform != nil ||
		got.RePublish != nil ||
		info.State.Msgs != 0 ||
		info.State.Bytes != 0 ||
		info.State.LastSeq != 0 {
		return out, errors.New("restore broker stream is not a fresh isolated epoch")
	}
	filter := "mp." + p.Stamp.Epoch + ".memories.owner.changed.v1"
	cc := jetstream.ConsumerConfig{
		Durable:         out.Consumer,
		FilterSubjects:  []string{filter},
		AckPolicy:       jetstream.AckExplicitPolicy,
		AckWait:         30 * time.Second,
		MaxAckPending:   128,
		MaxRequestBatch: 32,
		MaxDeliver:      -1,
		Metadata:        metadata,
	}
	consumer, err := js.Consumer(ctx, out.Stream, out.Consumer)
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		consumer, err = js.CreateConsumer(ctx, out.Stream, cc)
	}
	if err != nil {
		return out, fmt.Errorf("restore broker consumer unavailable: %w", err)
	}
	ci, err := consumer.Info(ctx)
	if err != nil {
		return out, err
	}
	cg := ci.Config
	if cg.Durable != cc.Durable || cg.AckPolicy != cc.AckPolicy || cg.AckWait != cc.AckWait ||
		cg.MaxAckPending != cc.MaxAckPending ||
		cg.MaxRequestBatch != cc.MaxRequestBatch ||
		cg.MaxDeliver != cc.MaxDeliver ||
		!reflect.DeepEqual(cg.FilterSubjects, cc.FilterSubjects) ||
		cg.FilterSubject != "" ||
		!restoreMetadataMatches(cg.Metadata, metadata) ||
		cg.DeliverSubject != "" || cg.DeliverGroup != "" || len(cg.BackOff) != 0 ||
		cg.ReplayPolicy != jetstream.ReplayInstantPolicy || cg.RateLimit != 0 ||
		cg.InactiveThreshold != 0 || cg.HeadersOnly || cg.MaxRequestExpires != 0 ||
		cg.MaxRequestMaxBytes != 0 || cg.OptStartSeq != 0 || cg.OptStartTime != nil ||
		cg.DeliverPolicy != jetstream.DeliverAllPolicy ||
		ci.Delivered.Stream != 0 ||
		ci.AckFloor.Stream != 0 ||
		ci.NumAckPending != 0 ||
		ci.NumPending != 0 {
		return out, errors.New("restore broker consumer checkpoint is not empty")
	}
	info, err = stream.Info(ctx)
	if err != nil {
		return out, err
	}
	if info.State.Consumers != 1 || info.State.LastSeq != 0 || info.State.Msgs != 0 {
		return out, errors.New("unexpected restore broker traffic or consumers")
	}
	out.StreamCreatedAt = info.Created.UTC()
	out.ConsumerCreatedAt = ci.Created.UTC()
	return out, nil
}

func AcknowledgeRestoreBroker(
	ctx context.Context,
	tx pgx.Tx,
	owner wire.EventRecovery,
	p wire.BrokerPlan,
	b wire.BrokerReceipt,
) error {
	digest, err := p.Digest()
	if err != nil {
		return err
	}
	if owner.Stamp != p.Stamp || b.Stamp != p.Stamp || p.Checkpoints[owner.Owner] != owner.Checkpoint ||
		b.CheckpointsSHA256 != digest ||
		b.Stream != StreamName(p.Stamp.Epoch) ||
		b.Consumer != DiscoveryConsumerName ||
		b.StreamCreatedAt.IsZero() ||
		b.ConsumerCreatedAt.IsZero() {
		return errors.New("broker proof does not match owner checkpoint")
	}
	tag, err := tx.Exec(
		ctx,
		`INSERT INTO runtime.restore_broker(restore_id,proof) VALUES($1,$2) ON CONFLICT(restore_id) DO UPDATE SET proof=excluded.proof WHERE runtime.restore_broker.proof=excluded.proof`,
		p.Stamp.RestoreID,
		b,
	)
	if err == nil && tag.RowsAffected() != 1 {
		err = errors.New("previous broker activation identity changed")
	}
	return err
}

// NATS owns these server-version annotations; all application metadata must
// match exactly. Unknown keys are not silently accepted.
func restoreMetadataMatches(actual, expected map[string]string) bool {
	for key, value := range expected {
		if actual[key] != value {
			return false
		}
	}
	for key := range actual {
		if _, ok := expected[key]; ok {
			continue
		}
		switch key {
		case "_nats.level", "_nats.req.level", "_nats.ver":
		default:
			return false
		}
	}
	return true
}
