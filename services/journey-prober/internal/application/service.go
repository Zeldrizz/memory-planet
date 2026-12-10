// Package application connects prepared control data to the continuous prober.
package application

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"memoryplanet/journey-prober/internal/publicapi"
	"memoryplanet/journey-prober/internal/runner"
	"memoryplanet/journey-prober/internal/scenario"
	"memoryplanet/platform/journey"
)

func Serve(ctx context.Context, c Config, f Fixture, state string, log *slog.Logger) error {
	roots, err := roots(c.CAFile)
	if err != nil {
		return err
	}
	client := func(credentials publicapi.Credentials) (*publicapi.Client, error) {
		return publicapi.New(publicapi.Options{Origin: c.Origin, ObjectOrigins: c.ObjectOrigins, Roots: roots, Credentials: credentials})
	}
	owner, err := client(c.Owner)
	if err != nil {
		return err
	}
	defer owner.Close()
	reader, err := client(c.Reader)
	if err != nil {
		return err
	}
	defer reader.Close()
	reads, err := scenario.NewReads(owner, f.Baseline)
	if err != nil {
		return err
	}
	if err = checkState(state); err != nil {
		return err
	}
	mutations, err := scenario.OpenMutations(filepath.Join(state, "mutations.db"), owner, reader, f.Baseline, f.Mutations)
	if err != nil {
		return err
	}
	defer mutations.Close()
	ledger, err := journey.Open(filepath.Join(state, "availability.db"))
	if err != nil {
		return err
	}
	defer ledger.Close()
	if err = markState(state); err != nil {
		return err
	}
	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}), journey.NewAvailability(ledger))
	metrics := runner.NewMetrics(registry)
	engine := runner.Runner{Reads: reads, Mutations: mutations, Calendar: ledger, Metrics: metrics, Log: log}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{EnableOpenMetrics: true, MaxRequestsInFlight: 2, Timeout: 3 * time.Second}))
	for _, path := range []string{"GET /livez", "GET /readyz"} {
		mux.HandleFunc(path, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	}
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 4 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
	listener, err := net.Listen("tcp", c.Listen)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	httpDone, runDone := make(chan error, 1), make(chan error, 1)
	go func() { httpDone <- server.Serve(listener) }()
	go func() { runDone <- engine.Run(ctx) }()
	log.Info("journey prober ready", "listen", listener.Addr().String())
	var result error
	httpFinished, runFinished := false, false
	select {
	case <-ctx.Done():
	case result = <-httpDone:
		httpFinished = true
	case result = <-runDone:
		runFinished = true
	}
	cancel()
	shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
	if err = server.Shutdown(shutdown); err != nil {
		server.Close()
	}
	stop()
	if !httpFinished {
		<-httpDone
	}
	if !runFinished {
		if stopped := <-runDone; result == nil {
			result = stopped
		}
	}
	if errors.Is(result, http.ErrServerClosed) || errors.Is(result, context.Canceled) {
		return nil
	}
	return result
}
