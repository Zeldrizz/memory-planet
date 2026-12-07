package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/runtimehealth"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/privacy-journal/internal/journal"
)

func run(ctx context.Context, logger *slog.Logger) error {
	if len(os.Args) == 3 && os.Args[1] == "probe" {
		return runtimehealth.Probe(ctx, os.Getenv("MP_DIAGNOSTICS_ADDR"), os.Args[2])
	}
	address := os.Getenv("MP_LISTEN")
	directory := os.Getenv("MP_JOURNAL_DIR")
	if address == "" || directory == "" {
		return errors.New("MP_LISTEN and MP_JOURNAL_DIR required")
	}
	tlsConfig, err := identitytls.Server(
		identitytls.Files{
			Certificate: os.Getenv("MP_TLS_CERT_FILE"),
			Key:         os.Getenv("MP_TLS_KEY_FILE"),
			CA:          os.Getenv("MP_TLS_CA_FILE"),
		},
	)
	if err != nil {
		return err
	}
	store, err := journal.Open(directory)
	if err != nil {
		return errors.New("journal storage initialization failed")
	}
	defer store.Close()
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return errors.New("journal listener unavailable")
	}
	defer listener.Close()
	logger.Info("privacy journal started", "transport", "mtls", "schema_version", 2)
	return runtimehealth.Run(
		ctx,
		os.Getenv("MP_DIAGNOSTICS_ADDR"),
		store.Ready,
		func(ctx context.Context) error {
			return servicehttp.Serve(ctx, listener, store.Handler(logger), tlsConfig)
		},
	)
}

func main() {
	logger := diagnostics.NewLogger(os.Stdout, "privacy-journal")
	slog.SetDefault(logger)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, logger); err != nil {
		logger.With(diagnostics.Cause(err)).Error("privacy journal stopped")
		os.Exit(1)
	}
}
