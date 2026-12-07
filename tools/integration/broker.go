// Command broker prepares an isolated JetStream integration fixture.
package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/nats-io/nats.go"

	"memoryplanet/platform/events"
	"memoryplanet/platform/identitytls"
)

func prepare(ctx context.Context) error {
	directory := filepath.Join(os.Getenv("MP_FIXTURE_DIR"), "pki", "operator")
	transport, err := identitytls.Client(identitytls.Files{
		Certificate: filepath.Join(directory, "cert.pem"),
		Key:         filepath.Join(directory, "key.pem"),
		CA:          filepath.Join(directory, "ca.pem"),
	}, "nats")
	if err != nil {
		return err
	}
	connection, stream, err := events.Connect(
		os.Getenv("MP_TEST_NATS_URL"), nats.Secure(transport),
		nats.CustomInboxPrefix("_INBOX.operator"),
	)
	if err != nil {
		return err
	}
	defer connection.Close()
	epoch := os.Getenv("MP_RECOVERY_EPOCH")
	if _, err = events.ConfigureStream(ctx, stream, epoch, events.StreamPolicy{Replicas: 1, MaxBytes: 512 << 20}); err != nil {
		return err
	}
	_, err = events.ConfigureConsumer(ctx, stream, epoch, "memories-media-events-v1",
		[]string{"mp." + epoch + ".media.asset.ready.v1"})
	return err
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := prepare(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "Isolated broker initialization failed:", err)
		os.Exit(1)
	}
	fmt.Println("Isolated broker stream and scoped consumer ready")
}
