package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"

	"memoryplanet/platform/identitytls"
	"memoryplanet/privacy-journal/internal/journal"
	"memoryplanet/privacy-journal/internal/witness"
)

type journalRuntime struct {
	handler http.Handler
	ready   func(context.Context) error
	close   func() error
}

func openJournal(ctx context.Context, logger *slog.Logger, files identitytls.Files) (journalRuntime, error) {
	mode := os.Getenv("MP_JOURNAL_MODE")
	directory := os.Getenv("MP_JOURNAL_DIR")
	replicas := os.Getenv("MP_JOURNAL_REPLICAS_FILE")
	witnessFile := os.Getenv("MP_JOURNAL_WITNESS_FILE")
	switch mode {
	case "coordinator":
		if replicas == "" || witnessFile == "" || directory != "" {
			return journalRuntime{}, errors.New("coordinator requires MP_JOURNAL_REPLICAS_FILE and MP_JOURNAL_WITNESS_FILE")
		}
		backend, err := journal.OpenReplicated(replicas, files)
		if err != nil {
			return journalRuntime{}, err
		}
		config, err := witness.LoadConfig(witnessFile)
		if err != nil {
			_ = backend.Close()
			return journalRuntime{}, err
		}
		ledger, err := witness.New(config)
		if err != nil {
			_ = backend.Close()
			return journalRuntime{}, err
		}
		checked := journal.NewAttested(backend, ledger)
		return journalRuntime{handler: journal.Handler(logger, checked), ready: checked.Ready, close: checked.Close}, nil
	case "replica", "standalone":
		if mode == "standalone" {
			host, _, err := net.SplitHostPort(os.Getenv("MP_LISTEN"))
			address := net.ParseIP(host)
			if err != nil || address == nil || !address.IsLoopback() || os.Getenv("MP_ENVIRONMENT") != "development" {
				return journalRuntime{}, errors.New("standalone journal is limited to loopback development")
			}
		}
		if directory == "" || replicas != "" || witnessFile != "" {
			return journalRuntime{}, errors.New("local journal requires only MP_JOURNAL_DIR")
		}
		store, err := journal.OpenContext(ctx, directory)
		if err != nil {
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				return journalRuntime{}, ctx.Err()
			}
			return journalRuntime{}, errors.New("journal storage initialization failed")
		}
		handler := store.Handler(logger)
		if mode == "replica" {
			handler = journal.ReplicaHandler(logger, store)
		}
		return journalRuntime{handler: handler, ready: store.Ready, close: store.Close}, nil
	default:
		return journalRuntime{}, errors.New("MP_JOURNAL_MODE must be coordinator, replica or standalone")
	}
}
