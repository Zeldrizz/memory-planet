// Package runtimehealth exposes process-local diagnostics on a private listener.
// A failed dependency affects readiness, never liveness. No user data is exposed.
package runtimehealth

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/telemetry"
)

type Check func(context.Context) error

// Run binds diagnostics before starting work and supervises both goroutines.
// The caller's work must honor cancellation and bound its shutdown. An empty
// address retains command-line/offline compatibility without another listener.
func Run(ctx context.Context, address string, ready Check, work func(context.Context) error) error {
	if address == "" {
		return work(ctx)
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return errors.New("diagnostics listener unavailable")
	}
	return supervise(ctx, listener, ready, work)
}

func supervise(
	ctx context.Context,
	listener net.Listener,
	ready Check,
	work func(context.Context) error,
) error {
	// Work can finish before Serve registers the listener with the server.
	// Close the listener on every exit, including that startup race.
	defer listener.Close()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	handler := http.NewServeMux()
	metrics := telemetry.Default()
	handler.Handle("GET /metrics", metrics.Handler())
	var draining atomic.Bool
	handler.HandleFunc("GET /health/live", func(w http.ResponseWriter, r *http.Request) {
		if draining.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	handler.HandleFunc("GET /health/ready", func(w http.ResponseWriter, r *http.Request) {
		check, stop := context.WithTimeout(r.Context(), 2*time.Second)
		defer stop()
		if draining.Load() || ready(check) != nil {
			metrics.Readiness.Set(0)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		metrics.Readiness.Set(1)
		w.WriteHeader(http.StatusNoContent)
	})
	server := &http.Server{
		ErrorLog:          diagnostics.HTTPErrorLog(slog.Default()),
		Handler:           handler,
		ReadHeaderTimeout: 2 * time.Second,
		WriteTimeout:      3 * time.Second,
		IdleTimeout:       10 * time.Second,
		MaxHeaderBytes:    8 << 10,
	}
	serving := make(chan error, 1)
	working := make(chan error, 1)
	go func() { serving <- server.Serve(listener) }()
	go func() { working <- work(ctx) }()
	var result error
	workFinished := false
	select {
	case <-ctx.Done():
	case result = <-working:
		workFinished = true
	case result = <-serving:
		if errors.Is(result, http.ErrServerClosed) {
			result = nil
		}
	}
	draining.Store(true)
	cancel()
	shutdown, stop := context.WithTimeout(context.Background(), 25*time.Second)
	defer stop()
	if err := server.Shutdown(shutdown); err != nil {
		_ = server.Close()
		result = errors.Join(result, errors.New("diagnostics shutdown deadline"))
	}
	if !workFinished {
		select {
		case err := <-working:
			if err != nil && !errors.Is(err, context.Canceled) {
				result = errors.Join(result, err)
			}
		case <-shutdown.Done():
			result = errors.Join(result, errors.New("runtime shutdown deadline"))
		}
	}
	return result
}
