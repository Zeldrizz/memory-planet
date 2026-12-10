package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/runtimehealth"
	"memoryplanet/platform/servicehttp"
)

func run(ctx context.Context, logger *slog.Logger) error {
	if len(os.Args) > 1 && strings.HasPrefix(os.Args[1], "witness-") {
		return witnessCommand(ctx, os.Args[1], os.Args[2:], os.Stdout)
	}
	if len(os.Args) > 1 && os.Args[1] == "manifest-verify" {
		if len(os.Args) != 2 {
			return errors.New("manifest-verify accepts pages on stdin only")
		}
		return verifyManifestStream(ctx, os.Stdin, os.Stdout)
	}
	if len(os.Args) > 1 && os.Args[1] == "manifest" {
		return offlineManifest(ctx, os.Args[2:], os.Stdout)
	}
	if len(os.Args) == 3 && os.Args[1] == "probe" {
		return runtimehealth.Probe(ctx, os.Getenv("MP_DIAGNOSTICS_ADDR"), os.Args[2])
	}
	address := os.Getenv("MP_LISTEN")
	if address == "" {
		return errors.New("MP_LISTEN required")
	}
	files := identitytls.Files{
		Certificate: os.Getenv("MP_TLS_CERT_FILE"),
		Key:         os.Getenv("MP_TLS_KEY_FILE"),
		CA:          os.Getenv("MP_TLS_CA_FILE"),
	}
	tlsConfig, err := identitytls.Server(files)
	if err != nil {
		return err
	}
	storage, err := openJournal(logger, files)
	if err != nil {
		return err
	}
	defer storage.close()
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return errors.New("journal listener unavailable")
	}
	defer listener.Close()
	logger.Info("privacy journal started", "transport", "mtls", "schema_version", 2, "mode", os.Getenv("MP_JOURNAL_MODE"))
	return runtimehealth.Run(
		ctx,
		os.Getenv("MP_DIAGNOSTICS_ADDR"),
		storage.ready,
		func(ctx context.Context) error {
			return servicehttp.Serve(ctx, listener, storage.handler, tlsConfig)
		},
	)
}

func main() {
	output := os.Stdout
	if len(os.Args) > 1 && (os.Args[1] == "manifest" || os.Args[1] == "manifest-verify" || strings.HasPrefix(os.Args[1], "witness-")) {
		output = os.Stderr
	}
	logger := diagnostics.NewLogger(output, "privacy-journal")
	slog.SetDefault(logger)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, logger); err != nil {
		logger.With(diagnostics.Cause(err)).Error("privacy journal stopped")
		os.Exit(1)
	}
}
