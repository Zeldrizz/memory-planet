package worker

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	wire "memoryplanet/contracts/events"

	"memoryplanet/discovery/internal/config"
	"memoryplanet/discovery/internal/projector"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/events"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

const ConsumerName = events.DiscoveryConsumerName

// Repository contains local projection operations. The delivery store supplies
// the guarded transaction; the worker never selects or owns a SQL pool.
type Repository interface {
	projector.Repository
	ProjectionEvent(context.Context, pgx.Tx, wire.Envelope) error
}

func Run(
	ctx context.Context,
	c config.Config,
	store Repository,
	deliveries events.DeliveryStore,
	logger *slog.Logger,
) error {
	tls, err := identitytls.Client(c.TLS, "memories")
	if err != nil {
		return err
	}
	client := servicehttp.Client(tls)
	defer client.CloseIdleConnections()
	work := projector.Worker{
		Repository: store,
		Source:     projector.HTTPSource{RPC: servicehttp.RPC{HTTP: client, Endpoint: c.MemoriesURL}},
		Epoch:      c.Epoch,
	}
	brokerTLS, err := identitytls.Client(c.TLS, "nats")
	if err != nil {
		return err
	}
	conn, js, err := events.Connect(
		os.Getenv("MP_NATS_URL"),
		nats.Secure(brokerTLS),
		nats.CustomInboxPrefix("_INBOX.discovery"),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			logger.With(diagnostics.Cause(err)).Error("discovery broker operation rejected")
		}),
	)
	if err != nil {
		return err
	}
	defer conn.Close()
	consumer, err := js.Consumer(ctx, events.StreamName(c.Epoch), ConsumerName)
	if err != nil {
		return errors.New("discovery consumer unavailable")
	}
	inbox := events.Consumer{
		Store:  deliveries,
		Epoch:  c.Epoch,
		Effect: store.ProjectionEvent,
	}
	var group sync.WaitGroup
	group.Go(func() { loop(ctx, time.Second, logger, "projection inventory", work.Inventory) })
	group.Go(func() { loop(ctx, 100*time.Millisecond, logger, "projection snapshot", work.Step) })
	group.Go(func() { loop(ctx, time.Second, logger, "projection cleanup", store.CollectOldPoints) })
	group.Go(func() {
		for ctx.Err() == nil {
			batch, err := consumer.Fetch(32, jetstream.FetchMaxWait(time.Second))
			if err == nil {
				for msg := range batch.Messages() {
					deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
					err = inbox.Process(deadline, msg)
					cancel()
					if err != nil && ctx.Err() == nil {
						logger.With(diagnostics.Cause(err)).Warn("projection event retry")
					}
				}
				err = batch.Error()
			}
			if err != nil && ctx.Err() == nil {
				logger.With(diagnostics.Cause(err)).Warn("projection subscription retry")
				if !pause(ctx, time.Second) {
					return
				}
			}
		}
	})
	group.Wait()
	return nil
}

func loop(
	ctx context.Context,
	interval time.Duration,
	logger *slog.Logger,
	name string,
	fn func(context.Context) error,
) {
	for ctx.Err() == nil {
		deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := fn(deadline)
		cancel()
		if err != nil && !errors.Is(err, projector.ErrIdle) && ctx.Err() == nil {
			logger.With(diagnostics.Cause(err)).Warn(name + " retry")
		}
		if !pause(ctx, interval) {
			return
		}
	}
}
func pause(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// ConfigureBroker is an explicit operator command; the runtime certificate has
// no stream or consumer creation permissions.
func ConfigureBroker(ctx context.Context) error {
	policy, err := events.ParseStreamPolicy(
		os.Getenv("MP_NATS_STREAM_REPLICAS"), os.Getenv("MP_NATS_STREAM_MAX_BYTES"),
	)
	if err != nil {
		return err
	}
	files := identitytls.Files{
		Certificate: os.Getenv("MP_TLS_CERT_FILE"),
		Key:         os.Getenv("MP_TLS_KEY_FILE"),
		CA:          os.Getenv("MP_TLS_CA_FILE"),
	}
	tls, err := identitytls.Client(files, "nats")
	if err != nil {
		return err
	}
	conn, js, err := events.Connect(
		os.Getenv("MP_NATS_URL"),
		nats.Secure(tls),
		nats.CustomInboxPrefix("_INBOX.operator"),
	)
	if err != nil {
		return err
	}
	defer conn.Close()
	epoch := os.Getenv("MP_RECOVERY_EPOCH")
	if _, err = events.ConfigureStream(ctx, js, epoch, policy); err != nil {
		return err
	}
	_, err = events.ConfigureConsumer(
		ctx,
		js,
		epoch,
		ConsumerName,
		[]string{"mp." + epoch + ".memories.owner.changed.v1"},
	)
	return err
}
