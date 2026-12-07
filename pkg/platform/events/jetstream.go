package events

import (
	"context"
	"errors"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type JetStreamPublisher struct {
	Stream jetstream.JetStream
}

func (p JetStreamPublisher) Publish(ctx context.Context, subject, id string, body []byte) error {
	_, err := p.Stream.Publish(ctx, subject, body, jetstream.WithMsgID(id))
	return err
}

// Connect uses the caller's scoped credentials and transport policy. The URL
// contains no user credentials and is never included in errors returned here.
func Connect(server string, options ...nats.Option) (*nats.Conn, jetstream.JetStream, error) {
	base := []nats.Option{
		nats.Timeout(2 * time.Second),
		nats.ReconnectWait(time.Second),
		nats.MaxReconnects(-1),
		nats.ReconnectBufSize(0),
	}
	connection, err := nats.Connect(server, append(base, options...)...)
	if err != nil {
		return nil, nil, errors.New("event broker connection unavailable")
	}
	stream, err := jetstream.New(connection)
	if err != nil {
		connection.Close()
		return nil, nil, errors.New("event broker initialization failed")
	}
	return connection, stream, nil
}
