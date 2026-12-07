package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/runtimehealth"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/telemetry"
	"memoryplanet/web-bff/internal/config"
	"memoryplanet/web-bff/internal/transport"
	"memoryplanet/web-bff/internal/upstream"
)

func run(ctx context.Context, logger *slog.Logger) error {
	if len(os.Args) == 3 && os.Args[1] == "probe" {
		return runtimehealth.Probe(ctx, os.Getenv("MP_DIAGNOSTICS_ADDR"), os.Args[2])
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	release := os.Getenv("MP_RELEASE")
	if release != "" {
		logger = logger.With("release", release)
		slog.SetDefault(logger)
	}
	clients := make(map[string]upstream.Client, 5)
	for owner, endpoint := range cfg.Endpoints {
		tls, err := identitytls.Client(cfg.TLS, owner)
		if err != nil {
			return err
		}
		client := servicehttp.ClientWithHeaderTimeout(tls, 8*time.Second)
		defer client.CloseIdleConnections()
		clients[owner] = upstream.Client{HTTP: client, Endpoint: endpoint}
	}
	facade := transport.Server{
		Metrics:  telemetry.Default().Registry,
		Release:  release,
		Instance: os.Getenv("MP_POD_NAME"),
		Config:   cfg,
		Clients:  clients,
		Logger:   logger,
		Streams:  make(chan struct{}, 16),
	}
	server := &http.Server{
		ErrorLog:          diagnostics.HTTPErrorLog(logger),
		Addr:              cfg.Listen,
		Handler:           facade.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    32 << 10,
		BaseContext:       func(net.Listener) context.Context { return context.WithoutCancel(ctx) },
	}
	listener, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return err
	}
	return runtimehealth.Run(ctx, os.Getenv("MP_DIAGNOSTICS_ADDR"),
		func(context.Context) error { return nil },
		func(ctx context.Context) error { return serve(ctx, server, listener) })
}

func serve(ctx context.Context, server *http.Server, listener net.Listener) error {
	finished := make(chan error, 1)
	go func() { finished <- server.Serve(listener) }()
	select {
	case err := <-finished:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		drain, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		if err := server.Shutdown(drain); err != nil {
			_ = server.Close()
			return err
		}
		return nil
	}
}

func main() {
	logger := diagnostics.NewLogger(os.Stdout, "web-bff")
	slog.SetDefault(logger)
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer cancel()
	if err := run(ctx, logger); err != nil {
		logger.With(diagnostics.Cause(err)).Error("service stopped")
		os.Exit(1)
	}
}
