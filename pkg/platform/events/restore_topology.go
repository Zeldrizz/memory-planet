package events

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go/jetstream"

	event "memoryplanet/contracts/events"
	wire "memoryplanet/contracts/recovery"
)

const DiscoveryConsumerName = event.DiscoveryConsumerName

// PrepareRestoreBroker exclusively uses a fresh epoch namespace. It refuses an
// existing stream with any delivered/purged history and never updates it into
// compliance. The prior stream remains untouched for operator diagnosis.
func PrepareRestoreBroker(
	ctx context.Context,
	js jetstream.JetStream,
	p wire.BrokerPlan,
	policy StreamPolicy,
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
	cfg, err := policy.streamConfig(p.Stamp.Epoch)
	if err != nil {
		return out, err
	}
	cfg.Metadata = metadata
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
	for _, subscription := range event.ApplicationSubscriptions() {
		cc := jetstream.ConsumerConfig{
			Durable: subscription.Name, FilterSubjects: []string{subscription.Subject(p.Stamp.Epoch)},
			AckPolicy: jetstream.AckExplicitPolicy, AckWait: 30 * time.Second, MaxAckPending: 128,
			MaxRequestBatch: 32, MaxDeliver: -1, MaxWaiting: 512, Replicas: policy.Replicas, Metadata: metadata,
		}
		consumer, err := js.Consumer(ctx, out.Stream, subscription.Name)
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
		if !compatibleConsumerPolicy(ci.Config, cc) || !restoreMetadataMatches(ci.Config.Metadata, metadata) ||
			ci.Delivered.Stream != 0 || ci.Delivered.Consumer != 0 || ci.AckFloor.Stream != 0 || ci.AckFloor.Consumer != 0 ||
			ci.NumAckPending != 0 || ci.NumPending != 0 || ci.NumWaiting != 0 || ci.NumRedelivered != 0 {
			return out, errors.New("restore broker consumer checkpoint is not empty or differs from policy")
		}
		receipt := wire.BrokerConsumer{Name: subscription.Name, Subject: subscription.Subject(p.Stamp.Epoch), CreatedAt: ci.Created.UTC()}
		switch subscription.Owner {
		case "discovery":
			out.Consumers.Discovery = receipt
			out.ConsumerCreatedAt = receipt.CreatedAt
		case "memories":
			out.Consumers.Memories = receipt
		case "media":
			out.Consumers.Media = receipt
		}
	}
	info, err = stream.Info(ctx)
	if err != nil {
		return out, err
	}
	if info.State.Consumers != len(event.ApplicationSubscriptions()) || info.State.LastSeq != 0 || info.State.Msgs != 0 {
		return out, errors.New("unexpected restore broker traffic or consumers")
	}
	out.StreamCreatedAt = info.Created.UTC()
	if err := out.ValidateCurrent(); err != nil {
		return out, err
	}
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
	checkpoint, err := checkpointForPrimary(ctx, tx, owner.Owner, p)
	if err != nil {
		return err
	}
	if owner.Stamp != p.Stamp || b.Stamp != p.Stamp || checkpoint != owner.Checkpoint ||
		b.CheckpointsSHA256 != digest ||
		b.Stream != StreamName(p.Stamp.Epoch) ||
		b.ValidateCurrent() != nil {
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
